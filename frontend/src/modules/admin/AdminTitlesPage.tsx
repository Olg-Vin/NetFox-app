import {
  Badge,
  Box,
  Button,
  Flex,
  Heading,
  HStack,
  Input,
  Select,
  Table,
  Tbody,
  Td,
  Text,
  Th,
  Thead,
  Tr,
} from '@chakra-ui/react';
import { useState } from 'react';
import { FiPlus } from 'react-icons/fi';
import { Link, useNavigate } from 'react-router-dom';
import { dateTime, money } from '@/core/format';
import type { Status } from '@/core/types';
import { useAdminTitlesQuery } from '@/modules/admin/api';
import { Empty, ErrorBox, Loading } from '@/ui/states';

export const statusBadge: Record<Status, [string, string]> = {
  draft: ['черновик', 'gray'],
  published: ['на витрине', 'green'],
  withdrawn: ['снят', 'red'],
};

export default function AdminTitlesPage() {
  const [q, setQ] = useState('');
  const [status, setStatus] = useState('');
  const [cursors, setCursors] = useState<string[]>([]);
  const cursor = cursors[cursors.length - 1];
  const { data, error, isLoading, isFetching, refetch } = useAdminTitlesQuery({ q, status, cursor });
  const nav = useNavigate();
  return (
    <>
      <Flex justify="space-between" align="center" mb={6} gap={3} wrap="wrap">
        <Heading size="lg">Каталог</Heading>
        <Button as={Link} to="/admin/titles/new" leftIcon={<FiPlus />}>
          Новый тайтл
        </Button>
      </Flex>
      <HStack mb={4} spacing={3} flexWrap="wrap">
        <Input
          maxW="sm"
          placeholder="Поиск по названию"
          value={q}
          onChange={(e) => {
            setQ(e.target.value);
            setCursors([]);
          }}
        />
        <Select
          w="auto"
          value={status}
          onChange={(e) => {
            setStatus(e.target.value);
            setCursors([]);
          }}
          aria-label="Статус"
        >
          <option value="">Все статусы</option>
          <option value="draft">Черновики</option>
          <option value="published">На витрине</option>
          <option value="withdrawn">Снятые</option>
        </Select>
      </HStack>
      {isLoading ? (
        <Loading />
      ) : error ? (
        <ErrorBox error={error} onRetry={refetch} />
      ) : !data?.items.length ? (
        <Empty title="Ничего нет" text="Создайте первый тайтл или измените фильтр." />
      ) : (
        <Box
          bg="bg.panel"
          borderRadius="xl"
          border="1px solid"
          borderColor="border"
          overflowX="auto"
          opacity={isFetching ? 0.6 : 1}
        >
          <Table size="sm">
            <Thead>
              <Tr>
                <Th>Название</Th>
                <Th>Тип</Th>
                <Th>Доступ</Th>
                <Th>Статус</Th>
                <Th>Изменён</Th>
              </Tr>
            </Thead>
            <Tbody>
              {data.items.map((t) => {
                const [label, color] = statusBadge[t.status];
                return (
                  <Tr
                    key={t.id}
                    cursor="pointer"
                    _hover={{ bg: 'whiteAlpha.50' }}
                    onClick={() => nav(`/admin/titles/${t.id}`)}
                  >
                    <Td>
                      <HStack>
                        <Box
                          w="10px"
                          h="10px"
                          borderRadius="full"
                          bg={`hsl(${t.poster_hue} 60% 50%)`}
                          flexShrink={0}
                        />
                        <Text fontWeight={500}>{t.name}</Text>
                        <Text color="fg.subtle">{t.year}</Text>
                      </HStack>
                    </Td>
                    <Td>{t.kind === 'film' ? 'фильм' : `сериал · ${t.episode_count}`}</Td>
                    <Td>
                      {[t.in_subscription && 'подписка', t.price_kopecks > 0 && money(t.price_kopecks)]
                        .filter(Boolean)
                        .join(' + ')}
                    </Td>
                    <Td>
                      <Badge colorScheme={color}>{label}</Badge>
                    </Td>
                    <Td whiteSpace="nowrap" color="fg.subtle">
                      {dateTime(t.updated_at)}
                    </Td>
                  </Tr>
                );
              })}
            </Tbody>
          </Table>
        </Box>
      )}
      <HStack mt={4} justify="flex-end">
        <Button
          size="sm"
          variant="ghost"
          colorScheme="gray"
          isDisabled={!cursors.length}
          onClick={() => setCursors(cursors.slice(0, -1))}
        >
          Назад
        </Button>
        <Button
          size="sm"
          variant="ghost"
          colorScheme="gray"
          isDisabled={!data?.next_cursor}
          onClick={() => data?.next_cursor && setCursors([...cursors, data.next_cursor])}
        >
          Дальше
        </Button>
      </HStack>
    </>
  );
}
