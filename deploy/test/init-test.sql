-- Роли для интеграционных тестов: владелец схем и роль данных (как в бою).
CREATE ROLE plenka_test LOGIN PASSWORD 'plenka_test' NOSUPERUSER;
CREATE ROLE plenka_test_app LOGIN PASSWORD 'plenka_test_app' NOSUPERUSER NOBYPASSRLS;
CREATE DATABASE plenka_test OWNER plenka_test;
