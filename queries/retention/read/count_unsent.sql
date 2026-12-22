SELECT COUNT(*)
FROM retention_publish
INNER JOIN
    retention_mapping
    ON
        retention_publish.interface = retention_mapping.interface
        AND retention_publish.path = retention_mapping.path
WHERE
    retention_publish.sent = FALSE
    AND (
        retention_publish.expiry_t_secs IS NULL
        OR retention_publish.expiry_t_secs >= ?
    );
