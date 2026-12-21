USE dta_ai;
GO

/*
    dbo.usp_Fill_API_Logs

    Moves unprocessed rows (Processed = 0) from dta_ai.dbo.DTA_AI_QUEUE into
    dbo.API_Logs, then sets Processed = 1 on every row it picked up.

    - Duplicates inside a batch are collapsed the same way as the source query:
      ROW_NUMBER() OVER (PARTITION BY REQUEST_ID, CREATED_DATE, SDP_API_ID
                         ORDER BY CREATED_DATE DESC) = 1
      (ID DESC is added as a tie-breaker so the result is deterministic).
    - Every row in the batch is marked Processed = 1, including the duplicates
      that were not inserted, so they are not picked up again.
    - The insert and the update run in one transaction: either both happen or
      neither does.
    - New API_Logs rows get Logs_Pocessed = 0 and Clicks_Processed = 0, ready for
      the jobs that read API_Logs later.
    - Rows are locked with UPDLOCK/READPAST, so two runs at the same time
      never take the same rows.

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

    DECLARE @Picked   INT = 1,
            @Inserted INT = 0,
            @TotalPicked   INT = 0,
            @TotalInserted INT = 0;

    CREATE TABLE #Batch (ID BIGINT NOT NULL PRIMARY KEY);

    WHILE @Picked > 0
    BEGIN
        BEGIN TRY
            BEGIN TRANSACTION;

            TRUNCATE TABLE #Batch;

            /* 1. Take a fixed set of unprocessed rows and lock them */
            INSERT INTO #Batch (ID)
            SELECT TOP (@BatchSize) Q.ID
            FROM dta_ai.dbo.DTA_AI_QUEUE Q WITH (UPDLOCK, READPAST, ROWLOCK)
            WHERE Q.Processed = 0
            ORDER BY Q.ID;

            SET @Picked = @@ROWCOUNT;

            IF @Picked > 0
            BEGIN
                /* 2. Insert the de-duplicated rows into API_Logs */
                ;WITH A AS
                (
                    SELECT  L.*,
                            ROW_NUMBER() OVER (PARTITION BY L.REQUEST_ID, L.CREATED_DATE, L.SDP_API_ID
                                               ORDER BY L.CREATED_DATE DESC, L.ID DESC) AS RN
                    FROM dta_ai.dbo.DTA_AI_QUEUE L
                    INNER JOIN #Batch B ON B.ID = L.ID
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

                /* 3. Mark the whole batch as processed */
                UPDATE Q
                SET    Q.Processed = 1
                FROM   dta_ai.dbo.DTA_AI_QUEUE Q
                INNER JOIN #Batch B ON B.ID = Q.ID;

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
