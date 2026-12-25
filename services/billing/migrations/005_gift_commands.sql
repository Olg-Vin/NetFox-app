-- ПКП-6: команды billing через Kafka (подарок фильма от службы поддержки).

-- Журнал принятых команд: id команды + хеш тела. Повтор с тем же телом —
-- штатная повторная доставка, с другим телом — нарушение контракта.
-- Позиция в Kafka (topic, partition, offset) — только для аудита.
CREATE TABLE command_inbox (
    consumer_name text NOT NULL,
    message_id    text NOT NULL,
    payload_hash  bytea NOT NULL,
    topic         text NOT NULL,
    partition_id  integer NOT NULL,
    offset_id     bigint NOT NULL,
    processed_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_name, message_id)
);

-- Подарок — заказ вида gift: сумма 0, без карты, сразу completed. Так он
-- попадает в ту же ленту заказов, в «Продажи» и в право на просмотр
-- (purchases), что и покупка.
ALTER TABLE orders DROP CONSTRAINT orders_kind_check;
ALTER TABLE orders ADD CONSTRAINT orders_kind_check CHECK (kind IN ('subscription', 'purchase', 'gift'));
ALTER TABLE orders DROP CONSTRAINT orders_amount_kopecks_check;
ALTER TABLE orders ADD CONSTRAINT orders_amount_check CHECK ((kind = 'gift' AND amount_kopecks = 0)
                                                          OR (kind <> 'gift' AND amount_kopecks > 0));
ALTER TABLE orders DROP CONSTRAINT orders_target;
ALTER TABLE orders ADD CONSTRAINT orders_target CHECK ((kind = 'subscription' AND plan_id IS NOT NULL AND title_id IS NULL)
                                                    OR (kind IN ('purchase', 'gift') AND title_id IS NOT NULL AND plan_id IS NULL));
