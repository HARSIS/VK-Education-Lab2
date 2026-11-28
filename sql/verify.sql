-- Ожидается одна строка со всеми true после однократного demo.sql на чистом проекте.
SELECT
  (SELECT count(*) FROM iceberg.silver.robot_history WHERE robot_id=1)=4 AS four_versions,
  (SELECT count(*) FROM iceberg.silver.robot_history WHERE robot_id=2)=1 AS unchanged_robot,
  (SELECT count(*) FROM iceberg.silver.robot_history WHERE robot_id=3 AND NOT is_current)=1 AS deleted_robot,
  (SELECT count(*) FROM iceberg.silver.robot_history WHERE is_current)=2 AS two_active,
  (SELECT count(*) FROM iceberg.silver.robot_history WHERE robot_id=1 AND is_current AND status='maintenance' AND responsible=from_utf8(from_hex('d0a1d0b8d0b4d0bed180d0bed0b2')))=1 AS latest_correct,
  (SELECT count(*) FROM iceberg.bronze.robot_events WHERE op='d' AND robot_id=3)>=1 AS delete_captured;

