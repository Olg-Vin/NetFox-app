import { Button, HStack, Select, Wrap, WrapItem } from '@chakra-ui/react';
import type { Filter } from '@/modules/catalog/api';
import { useGenresQuery } from '@/modules/catalog/api';

export function Filters({
  value,
  onChange,
  showKind,
}: {
  value: Filter;
  onChange: (f: Filter) => void;
  showKind?: boolean;
}) {
  const { data } = useGenresQuery();
  const set = (patch: Partial<Filter>) => onChange({ ...value, ...patch });
  return (
    <Wrap spacing={2} align="center">
      <WrapItem>
        <HStack spacing={1} bg="bg.panel" p={1} borderRadius="full" border="1px solid" borderColor="border">
          {[
            ['', 'Все'],
            ['subscription', 'В подписке'],
            ['purchase', 'Купить'],
          ].map(([v, l]) => (
            <Button
              key={v}
              size="xs"
              borderRadius="full"
              variant={(value.access ?? '') === v ? 'solid' : 'ghost'}
              colorScheme={(value.access ?? '') === v ? 'amber' : 'gray'}
              onClick={() => set({ access: v })}
            >
              {l}
            </Button>
          ))}
        </HStack>
      </WrapItem>
      {showKind && (
        <WrapItem>
          <Select
            size="sm"
            borderRadius="full"
            w="auto"
            value={value.kind ?? ''}
            onChange={(e) => set({ kind: e.target.value })}
            aria-label="Тип"
          >
            <option value="">Фильмы и сериалы</option>
            <option value="film">Только фильмы</option>
            <option value="series">Только сериалы</option>
          </Select>
        </WrapItem>
      )}
      <WrapItem>
        <Select
          size="sm"
          borderRadius="full"
          w="auto"
          value={value.genre ?? ''}
          onChange={(e) => set({ genre: e.target.value })}
          aria-label="Жанр"
        >
          <option value="">Любой жанр</option>
          {data?.items
            .filter((g) => g.count > 0)
            .map((g) => (
              <option key={g.name} value={g.name}>
                {g.name} ({g.count})
              </option>
            ))}
        </Select>
      </WrapItem>
      <WrapItem>
        <Select
          size="sm"
          borderRadius="full"
          w="auto"
          value={value.sort ?? 'new'}
          onChange={(e) => set({ sort: e.target.value })}
          aria-label="Сортировка"
        >
          <option value="new">Сначала новые в NetFox</option>
          <option value="year">По году выхода</option>
          <option value="name">По алфавиту</option>
        </Select>
      </WrapItem>
    </Wrap>
  );
}
