-- Let the batched relabel maintain blob_user_stats and blob_chart_rollups
-- itself, replacing the narrower switch from 000022.
--
-- Changing only a label leaves every count, size and cost as it was, but the
-- triggers do not know that. The rollup trigger re-reads the whole hour, 6-hour
-- and day around each changed row, once per statement, so relabeling a day of
-- 20,000 blobs in pages of 250 reads that day 80 times. The user stats trigger
-- gives the sender whatever label the page happened to write, so renaming an
-- old window mislabels the sender until the walk reaches the present.
--
-- A transaction that sets blob_indexer.relabeling to 'on' skips both. It must
-- change nothing but user_attribution, and must bring the labels in both
-- tables up to date itself. Otherwise these are the 000021 functions unchanged.
--
-- CREATE OR REPLACE FUNCTION only, idempotent, no explicit transaction
-- control; see README.md.

CREATE OR REPLACE FUNCTION blob_user_stats_blobs_update_statement_trigger()
RETURNS trigger AS $$
DECLARE
    delta RECORD;
BEGIN
    IF current_setting('blob_indexer.relabeling', true) = 'on' THEN
        RETURN NULL;
    END IF;
    -- Updates to columns this aggregate does not read, such as the fees and
    -- versioned hash the backfills write, change nothing; skip the recompute.
    IF NOT EXISTS (
        SELECT 1
        FROM new_blobs n
        JOIN old_blobs o ON o.id = n.id
        WHERE (n.chain_id, n.block_number, n.blob_index, n.tx_hash, n.from_address, n.user_attribution, n.blob_size_bytes, n.base_fee_per_blob_gas, n.tip_per_blob_gas, n.total_cost_wei, n.timestamp, n.max_fee_per_blob_gas, n.blob_gas_used, n.slot)
            IS DISTINCT FROM
            (o.chain_id, o.block_number, o.blob_index, o.tx_hash, o.from_address, o.user_attribution, o.blob_size_bytes, o.base_fee_per_blob_gas, o.tip_per_blob_gas, o.total_cost_wei, o.timestamp, o.max_fee_per_blob_gas, o.blob_gas_used, o.slot)
    ) THEN
        RETURN NULL;
    END IF;
    FOR delta IN
        SELECT
            chain_id,
            from_address,
            COALESCE(n.blob_count, 0) - COALESCE(o.blob_count, 0) AS blob_count,
            COALESCE(n.total_cost_wei, 0) - COALESCE(o.total_cost_wei, 0) AS total_cost_wei,
            n.user_attribution,
            n.last_timestamp,
            (COALESCE(o.user_attribution, '') <> '' AND COALESCE(n.user_attribution, '') = '')
                AS attribution_cleared
        FROM (
            SELECT
                chain_id,
                from_address,
                COUNT(*)::bigint AS blob_count,
                COALESCE(SUM(total_cost_wei::numeric), 0) AS total_cost_wei,
                COALESCE(NULLIF(MAX(BTRIM(user_attribution)), ''), '') AS user_attribution,
                MAX(timestamp) AS last_timestamp
            FROM new_blobs
            GROUP BY chain_id, from_address
        ) n
        FULL OUTER JOIN (
            SELECT
                chain_id,
                from_address,
                COUNT(*)::bigint AS blob_count,
                COALESCE(SUM(total_cost_wei::numeric), 0) AS total_cost_wei,
                COALESCE(NULLIF(MAX(BTRIM(user_attribution)), ''), '') AS user_attribution
            FROM old_blobs
            GROUP BY chain_id, from_address
        ) o USING (chain_id, from_address)
    LOOP
        IF delta.attribution_cleared THEN
            PERFORM blob_user_stats_refresh(delta.chain_id, delta.from_address);
        ELSE
            PERFORM blob_user_stats_apply_signed_delta(
                delta.chain_id, delta.from_address, delta.user_attribution,
                delta.blob_count, delta.total_cost_wei, delta.last_timestamp);
        END IF;
    END LOOP;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION blob_chart_rollups_update_statement_trigger()
RETURNS trigger AS $$
DECLARE
    affected RECORD;
BEGIN
    IF current_setting('blob_indexer.relabeling', true) = 'on' THEN
        RETURN NULL;
    END IF;
    -- Updates to columns this aggregate does not read, such as the fees and
    -- versioned hash the backfills write, change nothing; skip the recompute.
    IF NOT EXISTS (
        SELECT 1
        FROM new_blobs n
        JOIN old_blobs o ON o.id = n.id
        WHERE (n.chain_id, n.block_number, n.blob_index, n.tx_hash, n.from_address, n.user_attribution, n.blob_size_bytes, n.base_fee_per_blob_gas, n.tip_per_blob_gas, n.total_cost_wei, n.timestamp, n.max_fee_per_blob_gas, n.blob_gas_used, n.slot)
            IS DISTINCT FROM
            (o.chain_id, o.block_number, o.blob_index, o.tx_hash, o.from_address, o.user_attribution, o.blob_size_bytes, o.base_fee_per_blob_gas, o.tip_per_blob_gas, o.total_cost_wei, o.timestamp, o.max_fee_per_blob_gas, o.blob_gas_used, o.slot)
    ) THEN
        RETURN NULL;
    END IF;
    FOR affected IN
        SELECT DISTINCT
            r.chain_id,
            g.bucket_seconds,
            chart_rollup_bucket_start(r.timestamp, g.bucket_seconds) AS bucket_start,
            r.from_address
        FROM (
            SELECT chain_id, timestamp, from_address FROM old_blobs
            UNION
            SELECT chain_id, timestamp, from_address FROM new_blobs
        ) r
        CROSS JOIN LATERAL chart_rollup_bucket_seconds_for(r.timestamp) g
    LOOP
        PERFORM blob_chart_rollups_refresh(
            affected.chain_id, affected.bucket_seconds, affected.bucket_start, affected.from_address);
    END LOOP;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
