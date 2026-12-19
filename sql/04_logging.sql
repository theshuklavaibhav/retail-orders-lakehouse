-- Reconstructed audit table and ADF-compatible procedure signature.
CREATE TABLE dbo.pipeline_log (
 log_id INT IDENTITY(1,1) PRIMARY KEY,
 pipeline_name NVARCHAR(128) NOT NULL,
 run_id NVARCHAR(128) NOT NULL,
 status NVARCHAR(50) NOT NULL,
 rows_processed INT NOT NULL,
 message NVARCHAR(500) NULL,
 logged_at DATETIME2(7) NOT NULL DEFAULT SYSUTCDATETIME()
);
GO
CREATE OR ALTER PROCEDURE dbo.usp_log_run
 @pipeline_name NVARCHAR(128), @run_id NVARCHAR(128),
 @status NVARCHAR(50), @rows INT, @message NVARCHAR(500)
AS
BEGIN
 SET NOCOUNT ON;
 INSERT INTO dbo.pipeline_log (pipeline_name,run_id,status,rows_processed,message)
 VALUES (@pipeline_name,@run_id,@status,@rows,@message);
END;
GO
