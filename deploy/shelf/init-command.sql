-- База команд: владелец схемы (миграции, ретранслятор) и роль данных.
CREATE ROLE shelf_owner LOGIN PASSWORD 'shelf_owner_local' NOSUPERUSER;
CREATE ROLE shelf_app LOGIN PASSWORD 'shelf_app_local' NOSUPERUSER NOBYPASSRLS;
CREATE SCHEMA shelf AUTHORIZATION shelf_owner;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
