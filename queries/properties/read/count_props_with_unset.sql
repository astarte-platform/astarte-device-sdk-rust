SELECT COUNT(*)
FROM propcache
WHERE
    ownership = ?1
    AND state = ?2;
