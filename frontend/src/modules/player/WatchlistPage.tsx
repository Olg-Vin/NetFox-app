import { Box, Button, Heading, SimpleGrid, Text } from '@chakra-ui/react';
import { Link } from 'react-router-dom';
import { date } from '@/core/format';
import { useSetWatchMutation, useWatchlistQuery } from '@/modules/player/api';
import { Empty, ErrorBox, Loading } from '@/ui/states';
import { TitleCard } from '@/ui/TitleCard';
import { columns } from '@/modules/catalog/CatalogGrid';

export default function WatchlistPage() {
  const { data, error, isLoading, refetch } = useWatchlistQuery();
  const [setWatch] = useSetWatchMutation();
  if (isLoading) return <Loading />;
  if (error) return <ErrorBox error={error} onRetry={refetch} />;
  const items = data?.items ?? [];
  return (
    <>
      <Heading size="lg" mb={1}>
        Смотреть позже
      </Heading>
      <Text color="fg.subtle" mb={6}>
        {items.length ? 'Сначала — недавно добавленные.' : ''}
      </Text>
      {items.length === 0 ? (
        <Empty
          title="Список пуст"
          text="Нажмите на закладку на странице фильма — он появится здесь."
          action={
            <Button as={Link} to="/">
              На витрину
            </Button>
          }
        />
      ) : (
        <SimpleGrid columns={columns} spacing={{ base: 3, md: 5 }}>
          {items.map((i) => (
            <Box key={i.title_id}>
              <TitleCard
                id={i.title_id}
                name={i.title.name}
                hue={i.title.poster_hue}
                src={i.title.poster_url}
                age={i.title.age_rating}
                kind={i.title.kind}
                year={i.title.year}
                available={i.title.available}
                caption={i.title.available ? `добавлен ${date(i.added_at)}` : 'снят с показа'}
              />
              <Button
                size="xs"
                variant="ghost"
                colorScheme="gray"
                mt={1}
                onClick={() => setWatch({ id: i.title_id, on: false })}
              >
                Убрать
              </Button>
            </Box>
          ))}
        </SimpleGrid>
      )}
    </>
  );
}
