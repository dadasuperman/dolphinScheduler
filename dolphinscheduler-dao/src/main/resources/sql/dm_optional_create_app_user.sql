/*
 * Optional Dameng DM8+ prerequisite: create application user (not SYSDBA).
 *
 * Run ONCE as SYSDBA (or equivalent administrator), BEFORE executing dolphinscheduler_dm.sql,
 * if you want all scheduler tables owned by the application user.
 *
 * Recommended flow:
 *   1. Execute this script as SYSDBA.
 *   2. Connect as DOLPHINSCHEDULER / dolphinscheduler and run dolphinscheduler_dm.sql
 *      (JDBC URL user/password point to this account).
 *
 * If you already initialized tables as SYSDBA, do not re-run dolphinscheduler_dm.sql as the new user;
 * ask your DBA to migrate objects or grant appropriate privileges instead.
 *
 * Adjust username/password/tablespace names to your policy.
 */

-- CREATE USER with default schema same name as user (DM8 convention)
CREATE USER DOLPHINSCHEDULER IDENTIFIED BY "dolphinscheduler";

GRANT "PUBLIC","RESOURCE","SOI" TO DOLPHINSCHEDULER;


