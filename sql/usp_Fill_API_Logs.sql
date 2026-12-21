USE dta_ai;
GO

/*
    dbo.usp_Fill_API_Logs

    Fills dbo.API_Logs from the PIN-analysis query (A + B + C) for every row of
    dta_ai.dbo.DTA_AI_QUEUE that has Processed = 0, and sets Processed = 1 on
    those rows.

    Same logic as the original query:
      A  one row per REQUEST_ID, CREATED_DATE, SDP_API_ID (RN = 1),
         SDPErrorCode defaulted to 0
      B  per REQUEST_ID counts (PIN_SENT, InvalidPin, WrongLen, SameAsSC),
         counted over ALL queue rows of that request, only for requests with
         fewer than 100 PINs sent (LEFT JOIN, so requests with 100+ still get a
         row, with NULL counts)
      C  PinMethod from CGN.dbo.USERSESSIONSACTIONS
         ('pasted', 'manual', 'auto_suggested')

    Notes:
    - API_Logs.PinMethod must be VARCHAR (e.g. VARCHAR(20)); the text value is
      stored as it is.
    - [Empty] is NULL, as in the query.
    - DTA_AI_QUEUE has no key column, so rows are flagged and captured in one
      statement: UPDATE ... SET Processed = 1 OUTPUT ... INTO #Batch.
    - Flagging and inserting run in one transaction: either both happen or
      neither does. UPDLOCK/READPAST keeps two runs from taking the same rows.
    - New API_Logs rows get Logs_Pocessed = 0 and Clicks_Pocessed = 0.
    - Only rows older than @MinAgeMinutes (default 5) are taken, measured on
      CREATED_DATE (UTC) against the UTC time the procedure starts. Newer rows wait for
      the next run.

    Usage:
        EXEC dbo.usp_Fill_API_Logs;                    -- rows older than 5 min, 50,000 per batch
        EXEC dbo.usp_Fill_API_Logs @BatchSize = 10000, @MinAgeMinutes = 10;
*/
CREATE OR ALTER PROCEDURE dbo.usp_Fill_API_Logs
    @BatchSize     INT = 50000,
    @MinAgeMinutes INT = 5
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    DECLARE @Picked        INT = 1,
            @Inserted      INT = 0,
            @TotalPicked   INT = 0,
            @TotalInserted INT = 0,
            @Cutoff        DATETIME = DATEADD(MINUTE, -@MinAgeMinutes, GETUTCDATE());  -- CREATED_DATE is in UTC

    /* Empty copy of the queue columns used by part A, with the same data types */
    SELECT TOP (0) REQUEST_ID, CREATED_DATE, MSISDN, IP, SDP_API_ID, SDPErrorCode
    INTO #Batch
    FROM dta_ai.dbo.DTA_AI_QUEUE;

    WHILE @Picked > 0
    BEGIN
        BEGIN TRY
            BEGIN TRANSACTION;

            TRUNCATE TABLE #Batch;

            /* 1. Flag a batch of unprocessed rows and capture them */
            UPDATE TOP (@BatchSize) Q
            SET    Q.Processed = 1
            OUTPUT inserted.REQUEST_ID, inserted.CREATED_DATE, inserted.MSISDN,
                   inserted.IP, inserted.SDP_API_ID, inserted.SDPErrorCode
            INTO   #Batch
            FROM   dta_ai.dbo.DTA_AI_QUEUE Q WITH (UPDLOCK, READPAST, ROWLOCK)
            WHERE  Q.Processed = 0
              AND  Q.CREATED_DATE <= @Cutoff;

            SET @Picked = @@ROWCOUNT;

            IF @Picked > 0
            BEGIN
                /* 2. Run the query for this batch and insert the result */
                ;WITH A AS
                (
                    SELECT  REQUEST_ID, CREATED_DATE, MSISDN, IP, SDP_API_ID,
                            ISNULL(SDPErrorCode, 0) AS SDPErrorCode,
                            ROW_NUMBER() OVER (PARTITION BY REQUEST_ID, CREATED_DATE, SDP_API_ID
                                               ORDER BY CREATED_DATE DESC) AS RN
                    FROM #Batch
                ),
                BatchRequests AS
                (
                    SELECT DISTINCT REQUEST_ID FROM #Batch
                ),
                B AS
                (
                    SELECT  L.REQUEST_ID,
                            ISNULL(SUM(CASE WHEN L.PIN_SENT = 1 THEN 1 END), 0) AS PIN_SENT,
                            ISNULL(SUM(CASE WHEN L.SDPErrorCode = 10301 THEN 1 END), 0) AS InvalidPin,
                            ISNULL(SUM(CASE WHEN L.SDPErrorCode = 10301 AND L.PIN = CAST(S.SC_CODE AS VARCHAR(10)) THEN 1 END), 0) AS SameAsSC,
                            ISNULL(SUM(CASE WHEN L.SDPErrorCode = 10301
                                             AND L.PIN <> CAST(S.SC_CODE AS VARCHAR(10))
                                             AND TRY_CAST(L.PIN AS BIGINT) IS NOT NULL
                                             AND L.PIN <> CAST(YEAR(L.CREATED_DATE) AS VARCHAR(4))
                                             AND LEN(L.PIN) <> 4 THEN 1 END), 0) AS WrongLen
                    FROM dta_ai.dbo.DTA_AI_QUEUE L
                    INNER JOIN BatchRequests R ON R.REQUEST_ID = L.REQUEST_ID
                    LEFT JOIN SDP..CHANNELS   C ON C.CH_ID = L.CH_ID_FK
                    LEFT JOIN SDP..SHORTCODES S ON C.SC_ID_FK = S.SC_ID
                    GROUP BY L.REQUEST_ID
                    HAVING ISNULL(SUM(CASE WHEN L.PIN_SENT = 1 THEN 1 END), 0) < 100
                ),
                C AS
                (
                    SELECT  U.REQUESTID, U.PinMethod
                    FROM CGN.dbo.USERSESSIONSACTIONS U
                    INNER JOIN BatchRequests R ON R.REQUEST_ID = U.REQUESTID
                    WHERE U.PinMethod IN ('pasted', 'manual', 'auto_suggested')
                )
                INSERT INTO dbo.API_Logs
                (
                    REQUEST_ID, CREATED_DATE, MSISDN, IP, SDP_API_ID, SDPErrorCode,
                    PIN_SENT, InvalidPin, [Empty], WrongLen, SameAsSC, PinMethod,
                    Logs_Pocessed, Clicks_Pocessed
                )
                SELECT
                    A.REQUEST_ID, A.CREATED_DATE, A.MSISDN, A.IP, A.SDP_API_ID, A.SDPErrorCode,
                    B.PIN_SENT, B.InvalidPin, NULL, B.WrongLen, B.SameAsSC,
                    C.PinMethod,
                    0,                          -- Logs_Pocessed
                    0                           -- Clicks_Pocessed
                FROM A
                LEFT JOIN B ON B.REQUEST_ID = A.REQUEST_ID
                LEFT JOIN C ON C.REQUESTID  = A.REQUEST_ID
                WHERE A.RN = 1;

                SET @Inserted = @@ROWCOUNT;

                SET @TotalPicked   += @Picked;
                SET @TotalInserted += @Inserted;
            END

            COMMIT TRANSACTION;
        END TRY
        BEGIN CATCH
            IF @@TRANCOUNT > 0
                ROLLBACK TRANSACTION;
            THROW;
        END CATCH
    END

    SELECT @TotalPicked   AS QueueRowsProcessed,
           @TotalInserted AS ApiLogsRowsInserted;
END
GO
