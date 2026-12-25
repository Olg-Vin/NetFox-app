import { Button, Center, SimpleGrid, Skeleton, Stack } from '@chakra-ui/react';
import { useEffect, useRef, useState } from 'react';
import { duration, kindLabel, plural } from '@/core/format';
import type { Title } from '@/core/types';
import { useBrowseQuery, type Filter } from '@/modules/catalog/api';
import { Empty, ErrorBox } from '@/ui/states';
import { TitleCard } from '@/ui/TitleCard';

export const columns = { base: 2, sm: 3, md: 4, xl: 6, '2xl': 7, '3xl': 8, '4xl': 10 };

export const caption = (t: Title) =>
  t.kind === 'film'
    ? `${t.year} · ${duration(t.duration_sec)}`
    : `${kindLabel(t.kind)} · ${t.episode_count} ${plural(t.episode_count, 'серия', 'серии', 'серий')}`;

/**
 * Бесконечная лента из независимых страниц. Каждая страница — свой запрос по
 * курсору (keyset), поэтому:
 *  — повторный заход берёт страницы из кэша;
 *  — новая публикация не сдвигает уже загруженные страницы (в отличие от OFFSET);
 *  — смена фильтра просто начинает новую цепочку курсоров.
 */
export function CatalogGrid({ filter }: { filter: Filter }) {
  const key = JSON.stringify(filter);
  const [cursors, setCursors] = useState<string[]>(['']);
  useEffect(() => setCursors(['']), [key]);
  return (
    <Stack spacing={6}>
      {cursors.map((c, i) => (
        <Chunk
          key={`${key}|${c}`}
          filter={filter}
          cursor={c}
          first={i === 0}
          last={i === cursors.length - 1}
          onNext={(n) => setCursors((cs) => (cs.includes(n) ? cs : [...cs, n]))}
        />
      ))}
    </Stack>
  );
}

function Chunk({
  filter,
  cursor,
  first,
  last,
  onNext,
}: {
  filter: Filter;
  cursor: string;
  first: boolean;
  last: boolean;
  onNext: (c: string) => void;
}) {
  const { data, error, isLoading, refetch } = useBrowseQuery({ ...filter, cursor: cursor || undefined });
  const sentinel = useRef<HTMLDivElement>(null);
  const next = data?.next_cursor;
  useEffect(() => {
    if (!last || !next || !sentinel.current) return;
    const io = new IntersectionObserver((es) => es.some((e) => e.isIntersecting) && onNext(next), {
      rootMargin: '600px',
    });
    io.observe(sentinel.current);
    return () => io.disconnect();
  }, [last, next, onNext]);

  if (isLoading)
    return (
      <SimpleGrid columns={columns} spacing={{ base: 3, md: 5 }}>
        {Array.from({ length: first ? 12 : 6 }, (_, i) => (
          <Skeleton key={i} pt="150%" borderRadius="xl" startColor="ink.800" endColor="ink.700" />
        ))}
      </SimpleGrid>
    );
  if (error) return <ErrorBox error={error} onRetry={refetch} />;
  if (first && data && data.items.length === 0)
    return (
      <Empty
        title="Ничего не нашлось"
        text="Попробуйте убрать часть фильтров или поискать по другому слову."
      />
    );
  return (
    <>
      <SimpleGrid columns={columns} spacing={{ base: 3, md: 5 }}>
        {data?.items.map((t) => (
          <TitleCard
            key={t.id}
            id={t.id}
            name={t.name}
            hue={t.poster_hue}
            src={t.poster_url}
            year={t.year}
            age={t.age_rating}
            kind={t.kind}
            caption={caption(t)}
          />
        ))}
      </SimpleGrid>
      {last && next && (
        <Center ref={sentinel}>
          <Button variant="ghost" colorScheme="gray" onClick={() => onNext(next)}>
            Показать ещё
          </Button>
        </Center>
      )}
    </>
  );
}
