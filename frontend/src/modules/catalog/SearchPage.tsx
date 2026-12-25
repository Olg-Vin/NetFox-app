import { Heading, Text } from '@chakra-ui/react';
import { useSearchParams } from 'react-router-dom';
import { CatalogGrid } from '@/modules/catalog/CatalogGrid';

export default function SearchPage() {
  const [sp] = useSearchParams();
  const q = sp.get('q') ?? '';
  return (
    <>
      <Heading size="lg" mb={1}>
        Поиск
      </Heading>
      <Text color="fg.subtle" mb={6}>
        По запросу «{q}» — ищем по названию, оригинальному названию и описанию, с учётом словоформ.
      </Text>
      <CatalogGrid filter={{ q }} />
    </>
  );
}
