select *
from `rit_nndc-main`.audit.ingest_file_audit
order by checked_at desc;




CREATE SCHEMA IF NOT EXISTS `rit_nndc-main`.`transaction_test`;

CREATE TABLE if not exists `rit_nndc-main`.`transaction_test`.`test1`
(
    id INT
)
USING DELTA;

CREATE TABLE if not exists `rit_nndc-main`.`transaction_test`.`test2`
(
    id INT
)
USING DELTA;


BEGIN ATOMIC

INSERT INTO `rit_nndc-main`.`transaction_test`.`test1`
VALUES (1);

INSERT INTO `rit_nndc-main`.`transaction_test`.`test2`
VALUES (2);

END;

/* -------------------------------------------------------------------
            Sandbox for testing identity column and inserts */
 -------------------------------------------------------------------*/
drop schema if exists `rit_nndc-main`.`sandbox_identity` cascade;
CREATE SCHEMA `sandbox_identity`;

CREATE TABLE `rit_nndc-main`.`sandbox_identity`.`target_table`
(
    ID BIGINT GENERATED ALWAYS AS IDENTITY,
    NAME STRING
)
USING DELTA;


CREATE TABLE `rit_nndc-main`.`sandbox_identity`.staging_table
(
    NAME STRING
)
USING DELTA;

INSERT INTO `rit_nndc-main`.`sandbox_identity`.staging_table
VALUES
('Alice'),
('Bob'),
('Charlie');




SELECT *
FROM  `rit_nndc-main`.`sandbox_identity`.staging_table

    /* Tests */
    INSERT INTO `rit_nndc-main`.`sandbox_identity`.`target_table` by name
    SELECT *
    FROM `rit_nndc-main`.`sandbox_identity`.staging_table

    select * from `rit_nndc-main`.`sandbox_identity`.`target_table`  -- RESULT: SO INSERT 'BY NAME' WORKS!
