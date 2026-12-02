CREATE TABLE [oms].[customer_changes] (
    [change_id]          INT            NOT NULL,
    [change_ts]          DATETIME2 (0)  NOT NULL,
    [change_type]        NVARCHAR (20)  NOT NULL,
    [customer_unique_id] NVARCHAR (50)  NOT NULL,
    [full_name]          NVARCHAR (200) NULL,
    [email]              NVARCHAR (200) NULL,
    [phone]              NVARCHAR (30)  NULL,
    [zip_code_prefix]    NVARCHAR (10)  NULL,
    [city]               NVARCHAR (100) NULL,
    [state]              NVARCHAR (2)   NULL,
    [applied]            BIT            DEFAULT ((0)) NOT NULL,
    PRIMARY KEY CLUSTERED ([change_id] ASC)
);


GO

