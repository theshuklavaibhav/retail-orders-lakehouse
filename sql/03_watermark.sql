-- Reconstructed metadata setup; run on a new database only.
CREATE TABLE dbo.watermark (
 table_name NVARCHAR(128) PRIMARY KEY, last_modified DATETIME2(3) NOT NULL
);
INSERT INTO dbo.watermark (table_name,last_modified) VALUES ('retail.orders','1900-01-01');
GO
CREATE OR ALTER PROCEDURE dbo.usp_update_watermark
 @TableName NVARCHAR(128), @LastModified DATETIME2(3)
AS
BEGIN
 SET NOCOUNT ON;
 UPDATE dbo.watermark SET last_modified=@LastModified WHERE table_name=@TableName;
 IF @@ROWCOUNT=0 THROW 50001, 'Watermark entry not found.', 1;
END;
GO
