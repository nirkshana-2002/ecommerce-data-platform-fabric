CREATE TABLE [oms].[product_changes] (
    [change_id]            INT            NOT NULL,
    [change_ts]            DATETIME2 (0)  NOT NULL,
    [product_id]           NVARCHAR (50)  NOT NULL,
    [new_category_name_pt] NVARCHAR (100) NULL,
    [applied]              BIT            DEFAULT ((0)) NOT NULL,
    PRIMARY KEY CLUSTERED ([change_id] ASC)
);


GO

