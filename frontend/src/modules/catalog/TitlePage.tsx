import {
  Alert,
  AlertIcon,
  Badge,
  Box,
  Button,
  Grid,
  Heading,
  HStack,
  Icon,
  IconButton,
  Stack,
  Tab,
  TabList,
  TabPanel,
  TabPanels,
  Tabs,
  Tag,
  Text,
  Tooltip,
  Wrap,
} from '@chakra-ui/react';
import { useMemo, useState } from 'react';
import { FiBookmark, FiPlay } from 'react-icons/fi';
import { Link, useLocation, useNavigate, useParams } from 'react-router-dom';
import { asProblem } from '@/core/problem';
import { clock, date, duration, money, plural } from '@/core/format';
import type { Episode, Title } from '@/core/types';
import { useMeQuery } from '@/modules/account/api';
import { useOfferQuery, usePlansQuery } from '@/modules/billing/api';
import { CheckoutModal, type CheckoutTarget } from '@/modules/billing/CheckoutModal';
import { useTitleQuery } from '@/modules/catalog/api';
import { useSetWatchMutation, useTitleStateQuery } from '@/modules/player/api';
import { Poster } from '@/ui/Poster';
import { ErrorBox, FullPageMessage, Loading } from '@/ui/states';

function Episodes({ t, current }: { t: Title; current?: string }) {
  const seasons = useMemo(() => {
    const m = new Map<number, Episode[]>();
    (t.episodes ?? []).forEach((e) => m.set(e.season, [...(m.get(e.season) ?? []), e]));
    return [...m.entries()].sort((a, b) => a[0] - b[0]);
  }, [t.episodes]);
  const start = Math.max(
    0,
    seasons.findIndex(([, es]) => es.some((e) => e.id === current)),
  );
  return (
    <Tabs variant="soft-rounded" size="sm" defaultIndex={start} mt={{ base: 10, '2xl': 0 }}>
      <HStack justify="space-between" mb={3}>
        <Heading size="md">Серии</Heading>
        <TabList>
          {seasons.map(([s]) => (
            <Tab key={s} _selected={{ bg: 'whiteAlpha.200', color: 'white' }}>
              {s} сезон
            </Tab>
          ))}
        </TabList>
      </HStack>
      <TabPanels>
        {seasons.map(([s, es]) => (
          <TabPanel key={s} p={0}>
            <Stack spacing={2}>
              {es.map((e) => (
                <HStack
                  key={e.id}
                  as={Link}
                  to={`/watch/${t.id}?ep=${e.id}`}
                  p={3}
                  borderRadius="lg"
                  bg={e.id === current ? 'whiteAlpha.100' : 'bg.panel'}
                  border="1px solid"
                  borderColor={e.id === current ? 'amber.400' : 'border'}
                  _hover={{ borderColor: 'whiteAlpha.400' }}
                  spacing={4}
                >
                  <Text fontFamily="heading" color="fg.subtle" w="2.5rem" textAlign="right">
                    {e.number}
                  </Text>
                  <Text flex="1" fontWeight={500}>
                    {e.name}
                  </Text>
                  {e.id === current && <Badge colorScheme="amber">вы здесь</Badge>}
                  <Text color="fg.subtle" fontSize="sm">
                    {duration(e.duration_sec)}
                  </Text>
                </HStack>
              ))}
            </Stack>
          </TabPanel>
        ))}
      </TabPanels>
    </Tabs>
  );
}

export default function TitlePage() {
  const { id = '' } = useParams();
  const { data: t, error, isLoading, refetch } = useTitleQuery(id);
  const { data: me } = useMeQuery();
  const authed = !!me;
  const isViewer = me?.role === 'viewer';
  const { data: offer } = useOfferQuery(id, { skip: !isViewer });
  const { data: plans } = usePlansQuery(undefined, { skip: !isViewer });
  const { data: state } = useTitleStateQuery(id, { skip: !authed });
  const [setWatch] = useSetWatchMutation();
  const [target, setTarget] = useState<CheckoutTarget | null>(null);
  const nav = useNavigate();
  const loc = useLocation();

  if (isLoading) return <Loading />;
  if (asProblem(error)?.status === 404)
    return (
      <FullPageMessage code="404" title="Фильм недоступен" text="Его нет в каталоге или он снят с показа." />
    );
  if (error || !t) return <ErrorBox error={error} onRetry={refetch} />;

  const p = state?.progress;
  const resume = p && !p.finished && p.position_sec > 30;
  const login = () => nav('/login', { state: { from: loc.pathname } });

  const watchLabel = resume ? `Продолжить с ${clock(p.position_sec)}` : 'Смотреть';
  const month = plans?.items.find((x) => x.period_days <= 31);

  let primary;
  if (!me)
    primary = (
      <Button size="lg" leftIcon={<FiPlay />} onClick={login}>
        Войти и смотреть
      </Button>
    );
  else if (me.role === 'admin')
    // Администратор смотрит без оплаты — проверить карточку и серии.
    primary = (
      <HStack spacing={3} flexWrap="wrap">
        <Button size="lg" leftIcon={<FiPlay />} as={Link} to={`/watch/${t.id}`}>
          {watchLabel}
        </Button>
        <Button size="lg" variant="outline" colorScheme="gray" as={Link} to={`/admin/titles/${t.id}`}>
          Редактировать
        </Button>
      </HStack>
    );
  else if (offer?.can_watch)
    primary = (
      <Button size="lg" leftIcon={<FiPlay />} as={Link} to={`/watch/${t.id}`}>
        {watchLabel}
      </Button>
    );
  else
    primary = (
      <HStack spacing={3} flexWrap="wrap">
        {t.in_subscription && month && (
          <Button
            size="lg"
            leftIcon={<FiPlay />}
            onClick={() =>
              setTarget({
                kind: 'subscription',
                planId: month.id,
                label: month.name,
                amount: month.price_kopecks,
              })
            }
          >
            Смотреть по подписке — {money(month.price_kopecks)}/мес
          </Button>
        )}
        {t.price_kopecks > 0 && (
          <Button
            size="lg"
            variant={t.in_subscription ? 'outline' : 'solid'}
            onClick={() =>
              setTarget({
                kind: 'purchase',
                titleId: t.id,
                label: `«${t.name}» навсегда`,
                amount: t.price_kopecks,
              })
            }
          >
            Купить за {money(t.price_kopecks)}
          </Button>
        )}
      </HStack>
    );

  const series = t.kind === 'series';
  return (
    <Grid
      templateColumns={{ base: '1fr', '2xl': series ? 'minmax(0, 1.1fr) minmax(0, 1fr)' : '1fr' }}
      columnGap={12}
      alignItems="start"
      maxW={series ? undefined : '1600px'}
    >
      <Grid
        templateColumns={{ base: '1fr', md: '260px 1fr', '3xl': '320px 1fr' }}
        gap={{ base: 6, md: 10 }}
        alignItems="start"
      >
        <Box maxW={{ base: '200px', md: 'none' }}>
          <Poster
            name={t.name}
            hue={t.poster_hue}
            src={t.poster_url}
            age={t.age_rating}
            progress={resume ? p.position_sec / p.duration_sec : undefined}
          />
        </Box>
        <Stack spacing={5}>
          <Box>
            <Text color="fg.subtle" fontSize="sm" mb={2}>
              {t.kind === 'film' ? 'Фильм' : 'Сериал'} · {t.year} ·{' '}
              {t.kind === 'film'
                ? duration(t.duration_sec)
                : `${t.episode_count} ${plural(t.episode_count, 'серия', 'серии', 'серий')}`}
            </Text>
            <Heading size={{ base: 'lg', md: '2xl' }} lineHeight={1.05} overflowWrap="anywhere">
              {t.name}
            </Heading>
            {t.original_name && (
              <Text color="fg.subtle" mt={2}>
                {t.original_name}
              </Text>
            )}
          </Box>
          <Wrap spacing={2}>
            <Tag variant="outline" colorScheme="gray">
              {t.age_rating}+
            </Tag>
            {t.genres.map((g) => (
              <Tag key={g} as={Link} to={`/?genre=${encodeURIComponent(g)}`} variant="subtle">
                {g}
              </Tag>
            ))}
            {t.in_subscription && <Tag colorScheme="amber">в подписке</Tag>}
            {t.price_kopecks > 0 && <Tag colorScheme="purple">можно купить</Tag>}
          </Wrap>
          <Text color="fg.muted" fontSize="lg" maxW="3xl" whiteSpace="pre-line">
            {t.description}
          </Text>
          <HStack spacing={3} pt={2} flexWrap="wrap">
            {primary}
            {authed && (
              <Tooltip label={state?.in_watchlist ? 'Убрать из «Смотреть позже»' : 'Смотреть позже'}>
                <IconButton
                  size="lg"
                  variant={state?.in_watchlist ? 'solid' : 'outline'}
                  colorScheme={state?.in_watchlist ? 'amber' : 'gray'}
                  aria-label="Смотреть позже"
                  aria-pressed={!!state?.in_watchlist}
                  icon={<Icon as={FiBookmark} />}
                  onClick={() => setWatch({ id: t.id, on: !state?.in_watchlist })}
                />
              </Tooltip>
            )}
          </HStack>
          {offer?.owned && (
            <Text fontSize="sm" color="accent">
              Фильм ваш — куплен навсегда.
            </Text>
          )}
          {offer?.via === 'subscription' && offer.valid_until && (
            <Text fontSize="sm" color="fg.subtle">
              Доступен по подписке до {date(offer.valid_until)}
            </Text>
          )}
          {isViewer && me && !me.birth_date && t.age_rating >= 18 && (
            <Alert status="warning" borderRadius="lg" maxW="xl">
              <AlertIcon />
              Для фильмов 18+ укажите дату рождения в личном кабинете.
            </Alert>
          )}
        </Stack>
      </Grid>
      {series && <Episodes t={t} current={p?.episode_id} />}
      <CheckoutModal target={target} onClose={() => setTarget(null)} />
    </Grid>
  );
}
