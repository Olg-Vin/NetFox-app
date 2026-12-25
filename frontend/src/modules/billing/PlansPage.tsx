import {
  Badge,
  Box,
  Button,
  Heading,
  List,
  ListIcon,
  ListItem,
  SimpleGrid,
  Stack,
  Text,
} from '@chakra-ui/react';
import { useState } from 'react';
import { FiCheck } from 'react-icons/fi';
import { Link, useLocation, useNavigate } from 'react-router-dom';
import { date, money } from '@/core/format';
import { useMeQuery } from '@/modules/account/api';
import { usePlansQuery, useWalletQuery } from '@/modules/billing/api';
import { CheckoutModal, type CheckoutTarget } from '@/modules/billing/CheckoutModal';
import { ErrorBox, Loading } from '@/ui/states';

const perks = [
  'Все фильмы и сериалы с пометкой «в подписке»',
  'Продолжение с того же места на любом устройстве',
  'Без рекламы',
  'Отмена автопродления в один клик',
];

export default function PlansPage() {
  const { data, error, isLoading, refetch } = usePlansQuery();
  const { data: me } = useMeQuery();
  const { data: wallet } = useWalletQuery(undefined, { skip: !me });
  const [target, setTarget] = useState<CheckoutTarget | null>(null);
  const nav = useNavigate();
  const loc = useLocation();
  if (isLoading) return <Loading />;
  if (error) return <ErrorBox error={error} onRetry={refetch} />;
  const sub = wallet?.subscription;
  const month = data?.items.find((p) => p.period_days <= 31);
  return (
    <Box maxW="4xl" mx="auto">
      <Stack spacing={3} textAlign="center" mb={10}>
        <Heading size="xl">Подписка NetFox</Heading>
        <Text color="fg.muted">
          Один платёж — весь каталог подписки. Фильмы-премьеры можно купить отдельно навсегда.
        </Text>
        {sub && (
          <Text color="accent">
            У вас активна «{sub.plan_name}» до {date(sub.current_period_end)}. Новая оплата продлит срок.
          </Text>
        )}
      </Stack>
      <SimpleGrid columns={{ base: 1, md: 2 }} spacing={6}>
        {data?.items.map((p) => {
          const yearly = p.period_days > 31;
          const save =
            yearly && month ? Math.round(100 - (p.price_kopecks / (month.price_kopecks * 12)) * 100) : 0;
          return (
            <Stack
              key={p.id}
              spacing={5}
              p={7}
              borderRadius="2xl"
              bg="bg.panel"
              border="1px solid"
              borderColor={yearly ? 'amber.400' : 'border'}
              position="relative"
            >
              {save > 0 && (
                <Badge position="absolute" top={5} right={5} colorScheme="amber" variant="solid">
                  −{save}%
                </Badge>
              )}
              <Text fontWeight={600}>{p.name}</Text>
              <Text fontFamily="heading" fontSize="4xl" lineHeight={1}>
                {money(p.price_kopecks)}
                <Text as="span" fontSize="md" color="fg.subtle" fontFamily="body">
                  {' '}
                  / {yearly ? 'год' : 'месяц'}
                </Text>
              </Text>
              <List spacing={2} fontSize="sm" color="fg.muted">
                {perks.map((x) => (
                  <ListItem key={x}>
                    <ListIcon as={FiCheck} color="accent" />
                    {x}
                  </ListItem>
                ))}
              </List>
              <Button
                size="lg"
                variant={yearly ? 'solid' : 'outline'}
                onClick={() =>
                  me
                    ? setTarget({
                        kind: 'subscription',
                        planId: p.id,
                        label: p.name,
                        amount: p.price_kopecks,
                      })
                    : nav('/login', { state: { from: loc.pathname } })
                }
              >
                {me ? (sub ? 'Продлить' : 'Оформить') : 'Войти и оформить'}
              </Button>
            </Stack>
          );
        })}
      </SimpleGrid>
      <Text textAlign="center" mt={8} fontSize="sm" color="fg.subtle">
        Управлять автопродлением можно в <Link to="/cabinet">личном кабинете</Link>.
      </Text>
      <CheckoutModal target={target} onClose={() => setTarget(null)} />
    </Box>
  );
}
