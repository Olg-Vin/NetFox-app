import {
  Badge,
  Box,
  Button,
  Heading,
  HStack,
  Select,
  SimpleGrid,
  Stat,
  StatHelpText,
  StatLabel,
  StatNumber,
  Table,
  Tbody,
  Td,
  Text,
  Th,
  Thead,
  Tooltip,
  Tr,
} from '@chakra-ui/react';
import { useState } from 'react';
import { dateTime, money, orderStatus, planLabel } from '@/core/format';
import { useAdminOrdersQuery, useRefundOrderMutation, useRevenueQuery } from '@/modules/billing/api';
import { ErrorBox, Loading } from '@/ui/states';

function Bars({ days }: { days: { day: string; kopecks: number; orders: number }[] }) {
  const max = Math.max(1, ...days.map((d) => d.kopecks));
  return (
    <Box p={5} bg="bg.panel" borderRadius="xl" border="1px solid" borderColor="border">
      <Text fontWeight={600} mb={4}>
        Выручка за 30 дней
      </Text>
      <HStack align="end" spacing="3px" h="140px" role="img" aria-label="Выручка по дням">
        {days.map((d) => (
          <Tooltip
            key={d.day}
            label={`${new Date(d.day).toLocaleDateString('ru-RU')}: ${money(d.kopecks)}, заказов ${d.orders}`}
          >
            <Box
              flex="1"
              minH="2px"
              h={`${(d.kopecks / max) * 100}%`}
              bg={d.kopecks ? 'amber.400' : 'whiteAlpha.200'}
              borderTopRadius="sm"
              _hover={{ bg: 'amber.300' }}
            />
          </Tooltip>
        ))}
      </HStack>
    </Box>
  );
}

export default function AdminSalesPage() {
  const rev = useRevenueQuery(undefined, { pollingInterval: 15000 });
  const [status, setStatus] = useState('');
  const orders = useAdminOrdersQuery(status || undefined);
  const [refund, refunding] = useRefundOrderMutation();
  if (rev.isLoading) return <Loading />;
  if (rev.error || !rev.data) return <ErrorBox error={rev.error} onRetry={rev.refetch} />;
  const r = rev.data;
  return (
    <>
      <Heading size="lg" mb={6}>
        Продажи
      </Heading>
      <SimpleGrid columns={{ base: 2, md: 4 }} spacing={4} mb={6}>
        {[
          ['Выручка', money(r.total_kopecks), 'за всё время'],
          ['Оплачено заказов', String(r.completed_orders), `возвратов ${r.refunded_orders}`],
          ['Отказов банка', String(r.failed_orders), 'карта отклонена'],
          ['Активных подписок', String(r.active_subscriptions), 'сейчас'],
        ].map(([l, v, h]) => (
          <Stat key={l} p={5} bg="bg.panel" borderRadius="xl" border="1px solid" borderColor="border">
            <StatLabel color="fg.subtle">{l}</StatLabel>
            <StatNumber fontFamily="heading">{v}</StatNumber>
            <StatHelpText mb={0}>{h}</StatHelpText>
          </Stat>
        ))}
      </SimpleGrid>
      <Bars days={r.days} />
      <HStack mt={8} mb={3} justify="space-between">
        <Heading size="md">Заказы</Heading>
        <Select
          w="auto"
          size="sm"
          value={status}
          onChange={(e) => setStatus(e.target.value)}
          aria-label="Статус заказов"
        >
          <option value="">Все</option>
          <option value="completed">Оплаченные</option>
          <option value="failed">Отклонённые</option>
          <option value="charging">В обработке</option>
          <option value="refunded">Возвраты</option>
        </Select>
      </HStack>
      {orders.error ? (
        <ErrorBox error={orders.error} onRetry={orders.refetch} />
      ) : (
        <Box bg="bg.panel" borderRadius="xl" border="1px solid" borderColor="border" overflowX="auto">
          <Table size="sm">
            <Thead>
              <Tr>
                <Th>Когда</Th>
                <Th>Что</Th>
                <Th>Покупатель</Th>
                <Th isNumeric>Сумма</Th>
                <Th>Статус</Th>
                <Th />
              </Tr>
            </Thead>
            <Tbody>
              {orders.data?.items.map((o) => (
                <Tr key={o.id}>
                  <Td whiteSpace="nowrap">{dateTime(o.created_at)}</Td>
                  <Td>{o.kind === 'subscription' ? `Подписка · ${planLabel(o.plan_id)}` : o.title_name}</Td>
                  <Td fontFamily="mono" fontSize="xs" color="fg.subtle">
                    {o.user_id?.slice(0, 8)}
                  </Td>
                  <Td isNumeric>{money(o.amount_kopecks)}</Td>
                  <Td>
                    <Badge colorScheme={orderStatus[o.status]?.[1] ?? 'gray'} title={o.failure}>
                      {orderStatus[o.status]?.[0] ?? o.status}
                    </Badge>
                  </Td>
                  <Td>
                    {o.status === 'completed' && (
                      <Button
                        size="xs"
                        variant="outline"
                        isLoading={refunding.isLoading && refunding.originalArgs === o.id}
                        onClick={() => {
                          if (window.confirm('Вернуть деньги и закрыть доступ по этому заказу?'))
                            void refund(o.id);
                        }}
                      >
                        Вернуть
                      </Button>
                    )}
                  </Td>
                </Tr>
              ))}
            </Tbody>
          </Table>
        </Box>
      )}
    </>
  );
}
