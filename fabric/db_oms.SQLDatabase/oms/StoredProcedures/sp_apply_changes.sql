CREATE   PROCEDURE oms.sp_apply_changes
    @through_date DATE
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @cutoff DATETIME2(0) = DATEADD(DAY, 1, CAST(@through_date AS DATETIME2(0)));

    -- 1. new customers
    INSERT INTO oms.customers (customer_unique_id, full_name, email, phone,
                               zip_code_prefix, city, state, created_at, updated_at)
    SELECT customer_unique_id, full_name, email, phone,
           zip_code_prefix, city, state, change_ts, change_ts
    FROM oms.customer_changes
    WHERE applied = 0 AND change_type = 'NEW_CUSTOMER' AND change_ts < @cutoff;

    -- 2. address changes
    UPDATE c
    SET c.zip_code_prefix = ch.zip_code_prefix,
        c.city            = ch.city,
        c.state           = ch.state,
        c.updated_at      = ch.change_ts
    FROM oms.customers AS c
    JOIN oms.customer_changes AS ch ON ch.customer_unique_id = c.customer_unique_id
    WHERE ch.applied = 0 AND ch.change_type = 'ADDRESS_CHANGE' AND ch.change_ts < @cutoff;

    -- 3. product category corrections
    UPDATE p
    SET p.category_name_pt = pc.new_category_name_pt,
        p.updated_at       = pc.change_ts
    FROM oms.products AS p
    JOIN oms.product_changes AS pc ON pc.product_id = p.product_id
    WHERE pc.applied = 0 AND pc.change_ts < @cutoff;

    -- 4. remember what has been applied
    UPDATE oms.customer_changes SET applied = 1 WHERE applied = 0 AND change_ts < @cutoff;
    UPDATE oms.product_changes  SET applied = 1 WHERE applied = 0 AND change_ts < @cutoff;
END;

GO

