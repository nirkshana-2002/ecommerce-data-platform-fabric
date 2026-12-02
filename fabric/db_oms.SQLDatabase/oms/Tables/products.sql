CREATE TABLE [oms].[products] (
    [product_id]         NVARCHAR (50)   NOT NULL,
    [category_name_pt]   NVARCHAR (100)  NULL,
    [name_length]        DECIMAL (10, 2) NULL,
    [description_length] DECIMAL (10, 2) NULL,
    [photos_qty]         DECIMAL (10, 2) NULL,
    [weight_g]           DECIMAL (10, 2) NULL,
    [length_cm]          DECIMAL (10, 2) NULL,
    [height_cm]          DECIMAL (10, 2) NULL,
    [width_cm]           DECIMAL (10, 2) NULL,
    [updated_at]         DATETIME2 (0)   NOT NULL,
    PRIMARY KEY CLUSTERED ([product_id] ASC)
);


GO

