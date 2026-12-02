CREATE TABLE [oms].[sellers] (
    [seller_id]       NVARCHAR (50)  NOT NULL,
    [zip_code_prefix] NVARCHAR (10)  NULL,
    [city]            NVARCHAR (100) NULL,
    [state]           NVARCHAR (2)   NULL,
    [updated_at]      DATETIME2 (0)  NOT NULL,
    PRIMARY KEY CLUSTERED ([seller_id] ASC)
);


GO

