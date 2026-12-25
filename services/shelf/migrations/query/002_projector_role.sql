-- РХД-06, доработка: флаг plenka.projector может выставить любая роль, в том
-- числе роль чтения. Поэтому политика записи витрины привязана к роли
-- проектора — той, что накатывает миграции (владелец схемы: shelf_projector
-- на стенде, роль-владелец в тестах). Роль чтения с этим флагом по-прежнему
-- подпадает только под reader_tenant.
DROP POLICY projector_all ON item_projection;
CREATE POLICY projector_all ON item_projection TO CURRENT_USER
    USING (current_setting('plenka.projector', true) = 'on')
    WITH CHECK (current_setting('plenka.projector', true) = 'on');
