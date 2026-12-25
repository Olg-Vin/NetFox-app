import { Badge, Box, Button, Flex, Heading, HStack, Image, SimpleGrid, Stack, Text } from '@chakra-ui/react';
import { useMemo } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { clock } from '@/core/format';
import type { Kind } from '@/core/types';
import { useMeQuery } from '@/modules/account/api';
import { useWalletQuery } from '@/modules/billing/api';
import type { Filter } from '@/modules/catalog/api';
import { useBrowseQuery } from '@/modules/catalog/api';
import { CatalogGrid, columns } from '@/modules/catalog/CatalogGrid';
import { Filters } from '@/modules/catalog/Filters';
import { useContinueWatchingQuery } from '@/modules/player/api';
import { TitleCard } from '@/ui/TitleCard';

/** Фильтр живёт в URL: ссылку можно отправить, «назад» возвращает фильтр. */
function useUrlFilter(): [Filter, (f: Filter) => void] {
  const [sp, setSp] = useSearchParams();
  const f = useMemo<Filter>(
    () => ({
      genre: sp.get('genre') ?? '',
      access: sp.get('access') ?? '',
      sort: sp.get('sort') ?? '',
      kind: sp.get('kind') ?? '',
    }),
    [sp],
  );
  const set = (n: Filter) => {
    const p = new URLSearchParams();
    Object.entries(n).forEach(([k, v]) => v && p.set(k, v));
    setSp(p, { replace: true });
  };
  return [f, set];
}

function Hero() {
  const { data } = useBrowseQuery({ sort: 'new' });
  const { data: me } = useMeQuery();
  const { data: wallet } = useWalletQuery(undefined, { skip: !me });
  const t = data?.items[0];
  if (!t) return null;
  const subscribed = !!wallet?.subscription;
  return (
    <Box
      position="relative"
      borderRadius="2xl"
      overflow="hidden"
      mb={10}
      p={{ base: 6, md: 10 }}
      minH={{ base: '260px', md: '340px' }}
      minW={0}
      display="flex"
      alignItems="flex-end"
      bg={`linear-gradient(100deg, rgba(15,14,19,.96) 0%, rgba(15,14,19,.7) 45%, rgba(15,14,19,.1) 100%), radial-gradient(circle at 80% 30%, hsl(${t.poster_hue} 70% 45%), hsl(${(t.poster_hue + 40) % 360} 50% 12%) 70%)`}
      border="1px solid"
      borderColor="border"
    >
      {t.poster_url && (
        <Image
          src={t.poster_url}
          alt=""
          position="absolute"
          right={{ base: -10, md: 10 }}
          top="50%"
          transform="translateY(-50%) rotate(3deg)"
          h="88%"
          borderRadius="lg"
          boxShadow="0 20px 60px -10px rgba(0,0,0,.9)"
          opacity={{ base: 0.25, md: 1 }}
          display={{ base: 'none', sm: 'block' }}
        />
      )}
      <Stack spacing={4} maxW="xl" position="relative">
        <HStack>
          <Badge colorScheme="amber" variant="solid">
            Новинка
          </Badge>
          <Text fontSize="sm" color="fg.muted">
            {t.kind === 'film' ? 'Фильм' : 'Сериал'} · {t.year} · {t.age_rating}+
          </Text>
        </HStack>
        <Heading size={{ base: 'lg', md: '2xl' }} lineHeight={1.05} overflowWrap="anywhere">
          {t.name}
        </Heading>
        <Text color="fg.muted" noOfLines={3}>
          {t.description}
        </Text>
        <HStack spacing={3} flexWrap="wrap" rowGap={3}>
          <Button as={Link} to={`/title/${t.id}`} size={{ base: 'md', md: 'lg' }}>
            Подробнее
          </Button>
          {!subscribed && (
            <Button
              as={Link}
              to="/plans"
              size={{ base: 'md', md: 'lg' }}
              variant="outline"
              colorScheme="gray"
            >
              Подписка от 399 ₽
            </Button>
          )}
        </HStack>
      </Stack>
    </Box>
  );
}

function ContinueRow() {
  const { data: me } = useMeQuery();
  const { data } = useContinueWatchingQuery(undefined, { skip: !me, refetchOnMountOrArgChange: 30 });
  const items = data?.items.filter((i) => i.title.available) ?? [];
  if (items.length === 0) return null;
  return (
    <Box mb={10}>
      <Heading size="md" mb={4}>
        Продолжить просмотр
      </Heading>
      <SimpleGrid columns={columns} spacing={{ base: 3, md: 5 }}>
        {items.slice(0, 10).map((i) => (
          <TitleCard
            key={i.title_id}
            id={i.title_id}
            to={`/watch/${i.title_id}`}
            name={i.title.name}
            hue={i.title.poster_hue}
            src={i.title.poster_url}
            age={i.title.age_rating}
            kind={i.title.kind}
            year={i.title.year}
            progress={i.duration_sec ? i.position_sec / i.duration_sec : 0}
            caption={`Осталось ${clock(i.duration_sec - i.position_sec)}`}
          />
        ))}
      </SimpleGrid>
    </Box>
  );
}

export default function CatalogPage({ kind }: { kind?: Kind }) {
  const [f, setF] = useUrlFilter();
  const filter = { ...f, kind: kind ?? f.kind };
  const heading = kind === 'film' ? 'Фильмы' : kind === 'series' ? 'Сериалы' : 'Весь каталог';
  return (
    <>
      {!kind && <Hero />}
      {!kind && <ContinueRow />}
      <Flex
        justify="space-between"
        align={{ base: 'start', md: 'center' }}
        direction={{ base: 'column', md: 'row' }}
        gap={3}
        mb={5}
      >
        <Heading size={kind ? 'lg' : 'md'}>{heading}</Heading>
        <Filters value={filter} onChange={setF} showKind={!kind} />
      </Flex>
      <CatalogGrid filter={filter} />
    </>
  );
}
