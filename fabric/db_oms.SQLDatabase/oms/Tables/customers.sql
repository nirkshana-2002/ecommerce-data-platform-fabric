CREATE TABLE [oms].[customers] (
    [customer_unique_id] NVARCHAR (50)  NOT NULL,
    [full_name]          NVARCHAR (200) NULL,
    [email]              NVARCHAR (200) NULL,
    [phone]              NVARCHAR (30)  NULL,
    [zip_code_prefix]    NVARCHAR (10)  NULL,
    [city]               NVARCHAR (100) NULL,
    [state]              NVARCHAR (2)   NULL,
    [created_at]         DATETIME2 (0)  NOT NULL,
    [updated_at]         DATETIME2 (0)  NOT NULL,
    PRIMARY KEY CLUSTERED ([customer_unique_id] ASC)
);


GO

