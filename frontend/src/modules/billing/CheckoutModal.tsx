import {
  Alert,
  AlertDescription,
  AlertIcon,
  Box,
  Button,
  FormControl,
  FormErrorMessage,
  FormHelperText,
  FormLabel,
  HStack,
  Input,
  Modal,
  ModalBody,
  ModalCloseButton,
  ModalContent,
  ModalFooter,
  ModalHeader,
  ModalOverlay,
  Progress,
  Stack,
  Tag,
  Text,
  useToast,
  Wrap,
} from '@chakra-ui/react';
import { useEffect, useRef, useState } from 'react';
import { newKey } from '@/core/api';
import { money } from '@/core/format';
import type { Order } from '@/core/types';
import { useCheckoutMutation, useLazyOrderQuery } from '@/modules/billing/api';
import { useFormErrors } from '@/ui/useFormErrors';

export type CheckoutTarget =
  | { kind: 'subscription'; planId: string; label: string; amount: number }
  | { kind: 'purchase'; titleId: string; label: string; amount: number };

// Карты платёжного симулятора (adapter/paysim в billing).
const testCards = [
  ['4242 4242 4242 4242', 'успешно'],
  ['4000 0000 0000 0002', 'отказ банка'],
  ['4000 0000 0000 9995', 'недостаточно средств'],
  ['4000 0000 0000 0259', 'банк завис'],
] as const;

const groups = (s: string) =>
  s
    .replace(/\D/g, '')
    .slice(0, 16)
    .replace(/(.{4})/g, '$1 ')
    .trim();

/**
 * Ключ идемпотентности создаётся при открытии окна и живёт до успешной
 * оплаты: двойной клик, повтор после обрыва сети или F5 посреди запроса
 * не приведут к двойному списанию — billing вернёт тот же заказ.
 */
export function CheckoutModal({
  target,
  onClose,
  onPaid,
}: {
  target: CheckoutTarget | null;
  onClose: () => void;
  onPaid?: (o: Order) => void;
}) {
  const [card, setCard] = useState('');
  const [key, setKey] = useState(newKey);
  const [failed, setFailed] = useState('');
  const [waiting, setWaiting] = useState(false);
  const [checkout, { isLoading }] = useCheckoutMutation();
  const [fetchOrder] = useLazyOrderQuery();
  const err = useFormErrors();
  const toast = useToast();
  const alive = useRef(true);

  useEffect(() => {
    alive.current = true;
    if (target) {
      setCard('');
      setFailed('');
      setWaiting(false);
      setKey(newKey());
      err.clear();
    }
    return () => {
      alive.current = false;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [target]);

  if (!target) return null;

  const finish = (o: Order) => {
    if (o.status === 'completed') {
      toast({
        status: 'success',
        title: target.kind === 'subscription' ? 'Подписка оформлена' : 'Фильм куплен',
        description: `Списано ${money(o.amount_kopecks)} с карты •${o.card_last4}`,
      });
      onPaid?.(o);
      onClose();
    } else {
      // Отказ — новый ключ: следующая попытка будет новым заказом.
      setFailed(
        o.failure ??
          (o.status === 'refunded' ? 'Платёж отменён, деньги вернутся на карту' : 'Оплата не прошла'),
      );
      setKey(newKey());
    }
  };

  const poll = async (id: string) => {
    setWaiting(true);
    for (let i = 0; i < 40 && alive.current; i++) {
      await new Promise((r) => setTimeout(r, 1500));
      const r = await fetchOrder(id);
      const o = r.data;
      if (o && o.status !== 'charging' && o.status !== 'refunding') {
        setWaiting(false);
        return finish(o);
      }
    }
    setWaiting(false);
    setFailed('Банк не ответил. Статус заказа появится в личном кабинете — повторно платить не нужно.');
  };

  const pay = async () => {
    setFailed('');
    err.clear();
    try {
      const r = await checkout({
        kind: target.kind,
        plan_id: target.kind === 'subscription' ? target.planId : undefined,
        title_id: target.kind === 'purchase' ? target.titleId : undefined,
        card_number: card.replace(/\s/g, ''),
        key,
      }).unwrap();
      if (r.httpStatus === 202 || r.order.status === 'charging') return poll(r.order.id);
      finish(r.order);
    } catch (e) {
      err.take(e);
    }
  };

  const busy = isLoading || waiting;
  return (
    <Modal isOpen onClose={busy ? () => undefined : onClose} isCentered size="md">
      <ModalOverlay backdropFilter="blur(4px)" />
      <ModalContent bg="bg.panel" border="1px solid" borderColor="border">
        <ModalHeader>
          <Text fontSize="sm" color="fg.subtle" fontWeight={500}>
            Оплата
          </Text>
          {target.label}
        </ModalHeader>
        {!busy && <ModalCloseButton />}
        <ModalBody>
          <Stack spacing={5}>
            <HStack justify="space-between" p={4} borderRadius="lg" bg="bg.raised">
              <Text color="fg.muted">К оплате</Text>
              <Text fontFamily="heading" fontSize="xl">
                {money(target.amount)}
              </Text>
            </HStack>
            <FormControl isInvalid={!!err.fields.card_number}>
              <FormLabel>Номер карты</FormLabel>
              <Input
                inputMode="numeric"
                autoComplete="cc-number"
                placeholder="0000 0000 0000 0000"
                value={card}
                onChange={(e) => setCard(groups(e.target.value))}
                isDisabled={busy}
                fontFamily="mono"
                letterSpacing="0.08em"
              />
              {err.fields.card_number ? (
                <FormErrorMessage>{err.fields.card_number}</FormErrorMessage>
              ) : (
                <FormHelperText>
                  Храним только последние 4 цифры. Это учебный симулятор — деньги не списываются.
                </FormHelperText>
              )}
            </FormControl>
            <Box>
              <Text fontSize="xs" color="fg.subtle" mb={2}>
                Тестовые карты:
              </Text>
              <Wrap spacing={2}>
                {testCards.map(([n, l]) => (
                  <Tag
                    key={n}
                    as="button"
                    type="button"
                    size="sm"
                    variant="subtle"
                    cursor="pointer"
                    onClick={() => !busy && setCard(n)}
                    title={n}
                  >
                    {l}
                  </Tag>
                ))}
              </Wrap>
            </Box>
            {waiting && (
              <Box>
                <Text fontSize="sm" mb={2}>
                  Банк обрабатывает платёж дольше обычного. Ждём ответа — окно можно не закрывать.
                </Text>
                <Progress size="xs" isIndeterminate colorScheme="amber" borderRadius="full" />
              </Box>
            )}
            {(failed || err.general) && (
              <Alert status="error" borderRadius="lg">
                <AlertIcon />
                <AlertDescription>{failed || err.general}</AlertDescription>
              </Alert>
            )}
          </Stack>
        </ModalBody>
        <ModalFooter>
          <Button
            w="100%"
            size="lg"
            onClick={pay}
            isLoading={busy}
            loadingText={waiting ? 'Ждём банк' : 'Оплачиваем'}
            isDisabled={card.replace(/\s/g, '').length < 16}
          >
            Оплатить {money(target.amount)}
          </Button>
        </ModalFooter>
      </ModalContent>
    </Modal>
  );
}
