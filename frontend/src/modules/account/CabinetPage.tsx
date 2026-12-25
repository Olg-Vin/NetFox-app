import {
  Badge,
  Box,
  Button,
  FormControl,
  FormErrorMessage,
  FormLabel,
  Heading,
  HStack,
  Input,
  SimpleGrid,
  Stack,
  Switch,
  Tab,
  Table,
  TabList,
  TabPanel,
  TabPanels,
  Tabs,
  Tbody,
  Td,
  Text,
  Th,
  Thead,
  Tr,
  useToast,
} from '@chakra-ui/react';
import { useEffect, useState, type FormEvent } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { date, dateTime, money, orderStatus, planLabel } from '@/core/format';
import {
  useChangePasswordMutation,
  useDevicesQuery,
  useMeQuery,
  useRevokeDeviceMutation,
  useUpdateMeMutation,
} from '@/modules/account/api';
import { useAutoRenewMutation, useWalletQuery } from '@/modules/billing/api';
import { useHistoryQuery } from '@/modules/player/api';
import { Empty, ErrorBox, Loading } from '@/ui/states';
import { useFormErrors } from '@/ui/useFormErrors';

function Panel({ children, title }: { children: React.ReactNode; title?: string }) {
  return (
    <Box p={{ base: 4, md: 6 }} bg="bg.panel" borderRadius="xl" border="1px solid" borderColor="border">
      {title && (
        <Heading size="sm" mb={4}>
          {title}
        </Heading>
      )}
      {children}
    </Box>
  );
}

function Wallet() {
  const { data, error, isLoading, refetch } = useWalletQuery();
  const [autoRenew, ar] = useAutoRenewMutation();
  if (isLoading) return <Loading />;
  if (error || !data) return <ErrorBox error={error} onRetry={refetch} />;
  const s = data.subscription;
  return (
    <Stack spacing={5}>
      <SimpleGrid columns={{ base: 1, md: 2 }} spacing={5}>
        <Panel title="Подписка">
          {s ? (
            <Stack spacing={3}>
              <Text fontFamily="heading" fontSize="xl">
                {s.plan_name}
              </Text>
              <Text color="fg.muted">
                {s.cancel_at_period_end ? 'Закончится' : 'Продлится'} {date(s.current_period_end)}
              </Text>
              <HStack>
                <Switch
                  id="renew"
                  isChecked={!s.cancel_at_period_end}
                  isDisabled={ar.isLoading}
                  onChange={(e) => autoRenew(e.target.checked)}
                />
                <FormLabel htmlFor="renew" m={0}>
                  Автопродление
                </FormLabel>
              </HStack>
            </Stack>
          ) : (
            <Stack spacing={3} align="start">
              <Text color="fg.muted">
                Подписки нет. Фильмы из каталога подписки будут доступны сразу после оплаты.
              </Text>
              <Button as={Link} to="/plans" size="sm">
                Выбрать тариф
              </Button>
            </Stack>
          )}
        </Panel>
        <Panel title={`Покупки · ${data.purchases.length}`}>
          {data.purchases.length === 0 ? (
            <Text color="fg.muted">Купленные навсегда фильмы появятся здесь.</Text>
          ) : (
            <Stack spacing={2}>
              {data.purchases.map((p) => (
                <HStack key={p.title_id} justify="space-between">
                  <Text as={Link} to={`/title/${p.title_id}`} _hover={{ color: 'accent' }}>
                    {p.title_name}
                  </Text>
                  <Text fontSize="sm" color="fg.subtle">
                    {date(p.purchased_at)}
                  </Text>
                </HStack>
              ))}
            </Stack>
          )}
        </Panel>
      </SimpleGrid>
      <Panel title="Платежи">
        {data.orders.length === 0 ? (
          <Text color="fg.muted">Платежей ещё не было.</Text>
        ) : (
          <Box overflowX="auto">
            <Table size="sm">
              <Thead>
                <Tr>
                  <Th>Дата</Th>
                  <Th>Что</Th>
                  <Th>Карта</Th>
                  <Th isNumeric>Сумма</Th>
                  <Th>Статус</Th>
                </Tr>
              </Thead>
              <Tbody>
                {data.orders.map((o) => {
                  const [label, color] = orderStatus[o.status] ?? [o.status, 'gray'];
                  return (
                    <Tr key={o.id}>
                      <Td whiteSpace="nowrap">{dateTime(o.created_at)}</Td>
                      <Td>
                        {o.kind === 'subscription' ? `Подписка (${planLabel(o.plan_id)})` : o.title_name}
                      </Td>
                      <Td>•{o.card_last4}</Td>
                      <Td isNumeric>{money(o.amount_kopecks)}</Td>
                      <Td>
                        <Badge colorScheme={color} title={o.failure}>
                          {label}
                        </Badge>
                      </Td>
                    </Tr>
                  );
                })}
              </Tbody>
            </Table>
          </Box>
        )}
      </Panel>
    </Stack>
  );
}

function History() {
  const [cursor, setCursor] = useState<{ before?: string; before_id?: string }>({});
  const [stack, setStack] = useState<{ before?: string; before_id?: string }[]>([]);
  const { data, error, isLoading, isFetching, refetch } = useHistoryQuery(cursor);
  if (isLoading) return <Loading />;
  if (error || !data) return <ErrorBox error={error} onRetry={refetch} />;
  if (data.items.length === 0 && stack.length === 0)
    return <Empty title="История пуста" text="Здесь появится всё, что вы начинали смотреть." />;
  return (
    <Panel>
      <Stack spacing={1}>
        {data.items.map((v) => (
          <HStack key={v.id} justify="space-between" py={2} borderBottom="1px solid" borderColor="border">
            <Text
              as={Link}
              to={`/title/${v.title_id}`}
              color={v.title.available ? undefined : 'fg.subtle'}
              _hover={{ color: 'accent' }}
            >
              {v.title.name}
            </Text>
            <HStack spacing={3}>
              <Badge variant="outline" colorScheme={v.via === 'purchase' ? 'purple' : 'amber'}>
                {v.via === 'purchase' ? 'покупка' : 'подписка'}
              </Badge>
              <Text fontSize="sm" color="fg.subtle" whiteSpace="nowrap">
                {dateTime(v.started_at)}
              </Text>
            </HStack>
          </HStack>
        ))}
      </Stack>
      <HStack mt={4} justify="space-between">
        <Button
          size="sm"
          variant="ghost"
          colorScheme="gray"
          isDisabled={stack.length === 0}
          onClick={() => {
            setCursor(stack[stack.length - 1] ?? {});
            setStack(stack.slice(0, -1));
          }}
        >
          Новее
        </Button>
        <Button
          size="sm"
          variant="ghost"
          colorScheme="gray"
          isLoading={isFetching}
          isDisabled={!data.next.before}
          onClick={() => {
            setStack([...stack, cursor]);
            setCursor(data.next);
          }}
        >
          Раньше
        </Button>
      </HStack>
    </Panel>
  );
}

function Devices() {
  const { data, error, isLoading, refetch } = useDevicesQuery();
  const [revoke] = useRevokeDeviceMutation();
  if (isLoading) return <Loading />;
  if (error || !data) return <ErrorBox error={error} onRetry={refetch} />;
  return (
    <Panel>
      <Text color="fg.subtle" fontSize="sm" mb={4}>
        Каждый вход — отдельная сессия. Завершите ту, которую не узнаёте: устройство выйдет из аккаунта в
        течение 20 секунд.
      </Text>
      <Stack spacing={3}>
        {data.items.map((d) => (
          <HStack key={d.id} justify="space-between" p={3} bg="bg.raised" borderRadius="lg">
            <Box minW={0}>
              <Text fontWeight={500} noOfLines={1}>
                {d.user_agent || 'Неизвестное устройство'}{' '}
                {d.current && (
                  <Badge colorScheme="green" ml={2}>
                    это устройство
                  </Badge>
                )}
              </Text>
              <Text fontSize="sm" color="fg.subtle">
                {d.ip} · вход {dateTime(d.created_at)} · активность {dateTime(d.last_seen_at)}
              </Text>
            </Box>
            {!d.current && (
              <Button size="sm" variant="outline" colorScheme="red" onClick={() => revoke(d.id)}>
                Завершить
              </Button>
            )}
          </HStack>
        ))}
      </Stack>
    </Panel>
  );
}

function Profile() {
  const { data: me } = useMeQuery();
  const [name, setName] = useState('');
  const [birth, setBirth] = useState('');
  const [cur, setCur] = useState('');
  const [next, setNext] = useState('');
  const [update, u] = useUpdateMeMutation();
  const [change, c] = useChangePasswordMutation();
  const pe = useFormErrors();
  const pw = useFormErrors();
  const toast = useToast();
  useEffect(() => {
    if (me) {
      setName(me.display_name);
      setBirth(me.birth_date ?? '');
    }
  }, [me]);
  if (!me) return null;
  const saveProfile = async (e: FormEvent) => {
    e.preventDefault();
    pe.clear();
    try {
      await update({ display_name: name, birth_date: birth, revision: me.revision }).unwrap();
      toast({ status: 'success', title: 'Профиль сохранён' });
    } catch (x) {
      pe.take(x);
    }
  };
  const savePw = async (e: FormEvent) => {
    e.preventDefault();
    pw.clear();
    try {
      await change({ current_password: cur, new_password: next }).unwrap();
      setCur('');
      setNext('');
      toast({
        status: 'success',
        title: 'Пароль изменён',
        description: 'Другие устройства вышли из аккаунта.',
      });
    } catch (x) {
      pw.take(x);
    }
  };
  return (
    <SimpleGrid columns={{ base: 1, md: 2 }} spacing={5}>
      <Panel title="Профиль">
        <Stack as="form" spacing={4} onSubmit={saveProfile}>
          <FormControl>
            <FormLabel>Эл. почта</FormLabel>
            <Input value={me.email} isReadOnly variant="filled" />
          </FormControl>
          <FormControl isInvalid={!!pe.fields.display_name}>
            <FormLabel>Имя</FormLabel>
            <Input value={name} onChange={(e) => setName(e.target.value)} />
            <FormErrorMessage>{pe.fields.display_name}</FormErrorMessage>
          </FormControl>
          <FormControl isInvalid={!!pe.fields.birth_date}>
            <FormLabel>Дата рождения</FormLabel>
            <Input type="date" value={birth} onChange={(e) => setBirth(e.target.value)} />
            <FormErrorMessage>{pe.fields.birth_date}</FormErrorMessage>
          </FormControl>
          {pe.general && <Text color="red.300">{pe.general}</Text>}
          <Button type="submit" alignSelf="start" isLoading={u.isLoading}>
            Сохранить
          </Button>
        </Stack>
      </Panel>
      <Panel title="Пароль">
        <Stack as="form" spacing={4} onSubmit={savePw}>
          <FormControl isInvalid={!!pw.fields.current_password}>
            <FormLabel>Текущий пароль</FormLabel>
            <Input
              type="password"
              autoComplete="current-password"
              value={cur}
              onChange={(e) => setCur(e.target.value)}
            />
            <FormErrorMessage>{pw.fields.current_password}</FormErrorMessage>
          </FormControl>
          <FormControl isInvalid={!!pw.fields.new_password || !!pw.fields.password}>
            <FormLabel>Новый пароль</FormLabel>
            <Input
              type="password"
              autoComplete="new-password"
              value={next}
              onChange={(e) => setNext(e.target.value)}
            />
            <FormErrorMessage>{pw.fields.new_password ?? pw.fields.password}</FormErrorMessage>
          </FormControl>
          {pw.general && <Text color="red.300">{pw.general}</Text>}
          <Button type="submit" alignSelf="start" variant="outline" isLoading={c.isLoading}>
            Сменить пароль
          </Button>
        </Stack>
      </Panel>
    </SimpleGrid>
  );
}

const tabs = ['wallet', 'history', 'devices', 'profile'] as const;

export default function CabinetPage() {
  const { data: me } = useMeQuery();
  const [sp, setSp] = useSearchParams();
  const index = Math.max(0, tabs.indexOf((sp.get('tab') ?? 'wallet') as (typeof tabs)[number]));
  return (
    <>
      <Heading size="lg" mb={1}>
        Личный кабинет
      </Heading>
      <Text color="fg.subtle" mb={6}>
        {me?.display_name} · {me?.email}
      </Text>
      <Tabs index={index} onChange={(i) => setSp({ tab: tabs[i] ?? 'wallet' }, { replace: true })} isLazy>
        <TabList overflowX="auto" overflowY="hidden">
          <Tab whiteSpace="nowrap">Подписка и покупки</Tab>
          <Tab whiteSpace="nowrap">История просмотров</Tab>
          <Tab>Устройства</Tab>
          <Tab>Профиль</Tab>
        </TabList>
        <TabPanels>
          <TabPanel px={0}>
            <Wallet />
          </TabPanel>
          <TabPanel px={0}>
            <History />
          </TabPanel>
          <TabPanel px={0}>
            <Devices />
          </TabPanel>
          <TabPanel px={0}>
            <Profile />
          </TabPanel>
        </TabPanels>
      </Tabs>
    </>
  );
}
