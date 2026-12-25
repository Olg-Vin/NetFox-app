-- КП: захват на длинной очереди. Прежние частичные индексы пустели вместе с
-- очередью, и план, построенный по статистике «неотправленных нет», на каждую
-- строку читал outbox_agg_pending целиком: стоимость пачки росла как квадрат
-- очереди, на 4 000 событий захват не укладывался в statement_timeout 4 с.
-- Теперь очередь читается по seq и останавливается на пачке, а более ранняя
-- версия агрегата ищется по полному уникальному индексу (aggregate_id,
-- aggregate_version, event_type). Тест — kit/outbox, TestClaimStaysCheapOnLongBacklog.
CREATE INDEX outbox_queue ON outbox (seq) WHERE sent_at IS NULL AND quarantined_at IS NULL;
DROP INDEX outbox_ready;
DROP INDEX outbox_agg_pending;
