-- Let a batched relabel put off the blob_user_stats refresh that follows a
-- cleared label.
--
-- When an UPDATE leaves a sender's rows without a label, the trigger rescans
-- that sender's whole history to find the label to keep. One rescan per
-- statement is fine; relabeling a sender with millions of blobs a page at a
-- time would repeat it for every page. A transaction that sets
-- blob_indexer.defer_user_stats_refresh to 'on' skips the rescan and must set
-- blob_user_stats.user_attribution itself. Counts and costs are deltas and stay
-- correct either way. Otherwise this is the 000021 function unchanged.
--
-- CREATE OR REPLACE FUNCTION only, idempotent, no explicit transaction
-- control; see README.md.

CREATE OR REPLACE FUNCTION blob_user_stats_blobs_update_statement_trigger()
RETURNS trigger AS $$
DECLARE
    delta RECORD;
BEGIN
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
        IF delta.attribution_cleared
            AND current_setting('blob_indexer.defer_user_stats_refresh', true) IS DISTINCT FROM 'on' THEN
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
