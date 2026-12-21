USE dta_ai;
GO

/*
    dbo.usp_Fill_API_Logs

    Moves unprocessed rows (Processed = 0) from dta_ai.dbo.DTA_AI_QUEUE into
    dbo.API_Logs, and sets Processed = 1 on every row it picked up.

    - DTA_AI_QUEUE has no key column, so the rows are flagged and captured in
      one statement: UPDATE ... SET Processed = 1 OUTPUT inserted.* INTO #Batch.
      Exactly the rows that were flagged are the rows that get loaded.
    - Duplicates inside a batch are collapsed the same way as the source query:
      ROW_NUMBER() OVER (PARTITION BY REQUEST_ID, CREATED_DATE, SDP_API_ID
                         ORDER BY CREATED_DATE DESC) = 1
      Duplicates that are not inserted are still flagged, so they are not
      picked up again.
    - Flagging and inserting run in one transaction: either both happen or
      neither does.
    - Rows are locked with UPDLOCK/READPAST, so two runs at the same time
      never take the same rows.
    - New API_Logs rows get Logs_Pocessed = 0 and Clicks_Processed = 0, ready for
      the jobs that read API_Logs later.

    Usage:
        EXEC dbo.usp_Fill_API_Logs;                    -- everything pending, 50,000 per batch
        EXEC dbo.usp_Fill_API_Logs @BatchSize = 10000;
*/
CREATE OR ALTER PROCEDURE dbo.usp_Fill_API_Logs
    @BatchSize INT = 50000
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    DECLARE @Picked        INT = 1,
            @Inserted      INT = 0,
            @TotalPicked   INT = 0,
            @TotalInserted INT = 0;

    /* Empty copy of the queue columns we need, with the same data types */
    SELECT TOP (0)
        CREATED_DATE, REQUEST_ID, IP, MSISDN, SDP_API_ID, CH_ID_FK, PIN, HEID,
        MERCHANT_ID, TRACKER, RESPONSE, CGID, SourceID, LanguageID, CampaignID,
        AdGroupID, CreativeID, Placement, DeviceID, PhysicalLocation, SDPErrorCode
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
            OUTPUT inserted.CREATED_DATE, inserted.REQUEST_ID, inserted.IP, inserted.MSISDN,
                   inserted.SDP_API_ID, inserted.CH_ID_FK, inserted.PIN, inserted.HEID,
                   inserted.MERCHANT_ID, inserted.TRACKER, inserted.RESPONSE, inserted.CGID,
                   inserted.SourceID, inserted.LanguageID, inserted.CampaignID,
                   inserted.AdGroupID, inserted.CreativeID, inserted.Placement,
                   inserted.DeviceID, inserted.PhysicalLocation, inserted.SDPErrorCode
            INTO   #Batch
            FROM   dta_ai.dbo.DTA_AI_QUEUE Q WITH (UPDLOCK, READPAST, ROWLOCK)
            WHERE  Q.Processed = 0;

            SET @Picked = @@ROWCOUNT;

            IF @Picked > 0
            BEGIN
                /* 2. Insert the de-duplicated rows into API_Logs */
                ;WITH A AS
                (
                    SELECT  B.*,
                            ROW_NUMBER() OVER (PARTITION BY B.REQUEST_ID, B.CREATED_DATE, B.SDP_API_ID
                                               ORDER BY B.CREATED_DATE DESC) AS RN
                    FROM #Batch B
                )
                INSERT INTO dbo.API_Logs
                (
                    CREATED_DATE, REQUEST_ID, IP, MSISDN, SDP_API_ID, CH_ID_FK, PIN, HEID,
                    MERCHANT_ID, TRACKER, RESPONSE, CGID, SourceID, LanguageID, CampaignID,
                    AdGroupID, CreativeID, Placement, DeviceID, PhysicalLocation, SDPErrorCode,
                    Logs_Pocessed, Clicks_Processed
                )
                SELECT
                    A.CREATED_DATE, A.REQUEST_ID, A.IP, A.MSISDN, A.SDP_API_ID, A.CH_ID_FK, A.PIN, A.HEID,
                    A.MERCHANT_ID, A.TRACKER, A.RESPONSE, A.CGID, A.SourceID, A.LanguageID, A.CampaignID,
                    A.AdGroupID, A.CreativeID, A.Placement, A.DeviceID, A.PhysicalLocation,
                    ISNULL(A.SDPErrorCode, 0),
                    0,                          -- Logs_Pocessed
                    0                           -- Clicks_Processed
                FROM A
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
