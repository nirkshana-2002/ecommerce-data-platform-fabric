CREATE TABLE [etl].[watermark] (
    [entity]            NVARCHAR (50) NOT NULL,
    [last_extracted_ts] DATETIME2 (0) NOT NULL,
    PRIMARY KEY CLUSTERED ([entity] ASC)
);


GO

