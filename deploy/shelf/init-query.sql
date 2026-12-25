-- База чтения: проектор (владелец схемы, пишет витрину) и читатель (только SELECT).
CREATE ROLE shelf_projector LOGIN PASSWORD 'shelf_projector_local' NOSUPERUSER;
CREATE ROLE shelf_reader LOGIN PASSWORD 'shelf_reader_local' NOSUPERUSER NOBYPASSRLS;
CREATE SCHEMA shelf AUTHORIZATION shelf_projector;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
