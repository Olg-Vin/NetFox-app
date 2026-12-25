import {
  Alert,
  AlertDescription,
  AlertIcon,
  Badge,
  Box,
  Button,
  Checkbox,
  Flex,
  FormControl,
  FormErrorMessage,
  FormHelperText,
  FormLabel,
  Grid,
  Heading,
  HStack,
  IconButton,
  Input,
  Modal,
  ModalBody,
  ModalContent,
  ModalFooter,
  ModalHeader,
  ModalOverlay,
  NumberInput,
  NumberInputField,
  Radio,
  RadioGroup,
  Select,
  SimpleGrid,
  Slider,
  SliderFilledTrack,
  SliderThumb,
  SliderTrack,
  Stack,
  Switch,
  Table,
  Tbody,
  Td,
  Text,
  Textarea,
  Th,
  Thead,
  Tr,
  useDisclosure,
  useToast,
  Wrap,
  WrapItem,
} from '@chakra-ui/react';
import { useEffect, useRef, useState, type FormEvent } from 'react';
import { FiTrash2 } from 'react-icons/fi';
import { useNavigate, useParams } from 'react-router-dom';
import { asProblem } from '@/core/problem';
import type { Episode, Title } from '@/core/types';
import {
  useCreateTitleMutation,
  useDeleteEpisodeMutation,
  useDeleteTitleMutation,
  useEditTitleMutation,
  usePublishTitleMutation,
  useSaveEpisodeMutation,
  useWithdrawTitleMutation,
  useUploadPosterMutation,
  useDeletePosterMutation,
  type TitleFields,
} from '@/modules/admin/api';
import { statusBadge } from '@/modules/admin/AdminTitlesPage';
import { useGenresQuery, useTitleQuery } from '@/modules/catalog/api';
import { Poster } from '@/ui/Poster';
import { ErrorBox, Loading } from '@/ui/states';
import { useFormErrors } from '@/ui/useFormErrors';

const blank: TitleFields = {
  kind: 'film',
  name: '',
  original_name: '',
  year: new Date().getFullYear(),
  description: '',
  age_rating: 12,
  genres: [],
  duration_sec: 5400,
  in_subscription: true,
  price_kopecks: 0,
  poster_hue: 210,
  media: '',
};

const fromTitle = (t: Title): TitleFields => ({
  kind: t.kind,
  name: t.name,
  original_name: t.original_name,
  year: t.year,
  description: t.description,
  age_rating: t.age_rating,
  genres: t.genres,
  duration_sec: t.duration_sec,
  in_subscription: t.in_subscription,
  price_kopecks: t.price_kopecks,
  poster_hue: t.poster_hue,
  media: t.media ?? '',
});

function useConflictToast() {
  const toast = useToast();
  return (e: unknown) => {
    const p = asProblem(e as never);
    if (p?.status === 409 && p.code === 'stale') {
      toast({
        status: 'warning',
        title: 'Карточку уже изменил кто-то другой',
        description: 'Мы загрузили свежую версию — проверьте и повторите.',
      });
      return true;
    }
    return false;
  };
}

function Episodes({ t }: { t: Title }) {
  const [save, s] = useSaveEpisodeMutation();
  const [remove] = useDeleteEpisodeMutation();
  const nextNo = (season: number) =>
    Math.max(0, ...(t.episodes ?? []).filter((e) => e.season === season).map((e) => e.number)) + 1;
  const lastSeason = Math.max(1, ...(t.episodes ?? []).map((e) => e.season));
  const [draft, setDraft] = useState<Partial<Episode>>({
    season: lastSeason,
    number: nextNo(lastSeason),
    name: '',
    duration_sec: 2700,
    media: '',
  });
  const err = useFormErrors();
  const toast = useToast();
  useEffect(() => {
    setDraft((d) => ({ ...d, number: nextNo(d.season ?? 1) }));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [t.episodes?.length]);
  const add = async (e: FormEvent) => {
    e.preventDefault();
    err.clear();
    try {
      await save({ titleId: t.id, ...draft }).unwrap();
      setDraft({ ...draft, name: '' });
    } catch (x) {
      err.take(x);
    }
  };
  return (
    <Box mt={10}>
      <Heading size="md" mb={4}>
        Серии · {t.episodes?.length ?? 0}
      </Heading>
      {!!t.episodes?.length && (
        <Box bg="bg.panel" borderRadius="xl" border="1px solid" borderColor="border" overflowX="auto" mb={4}>
          <Table size="sm">
            <Thead>
              <Tr>
                <Th>Сезон</Th>
                <Th>Серия</Th>
                <Th>Название</Th>
                <Th isNumeric>Мин</Th>
                <Th>Видеофайл</Th>
                <Th />
              </Tr>
            </Thead>
            <Tbody>
              {t.episodes.map((e) => (
                <Tr key={e.id}>
                  <Td>{e.season}</Td>
                  <Td>{e.number}</Td>
                  <Td>{e.name}</Td>
                  <Td isNumeric>{Math.round(e.duration_sec / 60)}</Td>
                  <Td fontFamily="mono" fontSize="xs" color={e.media ? undefined : 'fg.subtle'}>
                    {e.media || 'демо-ролик'}
                  </Td>
                  <Td textAlign="right">
                    <IconButton
                      size="xs"
                      variant="ghost"
                      colorScheme="red"
                      aria-label={`Удалить серию ${e.number}`}
                      icon={<FiTrash2 />}
                      onClick={() =>
                        remove({ titleId: t.id, id: e.id })
                          .unwrap()
                          .catch((x) =>
                            toast({ status: 'error', title: asProblem(x)?.title ?? 'Не удалось удалить' }),
                          )
                      }
                    />
                  </Td>
                </Tr>
              ))}
            </Tbody>
          </Table>
        </Box>
      )}
      <Box
        as="form"
        onSubmit={add}
        p={4}
        bg="bg.panel"
        borderRadius="xl"
        border="1px dashed"
        borderColor="whiteAlpha.200"
      >
        <Grid
          templateColumns={{ base: '1fr 1fr', md: '80px 80px 1fr 90px 170px auto' }}
          gap={3}
          alignItems="end"
        >
          <FormControl isInvalid={!!err.fields.season}>
            <FormLabel fontSize="sm">Сезон</FormLabel>
            <NumberInput
              min={1}
              value={draft.season}
              onChange={(_, v) => setDraft({ ...draft, season: v || 1, number: nextNo(v || 1) })}
            >
              <NumberInputField />
            </NumberInput>
          </FormControl>
          <FormControl isInvalid={!!err.fields.number}>
            <FormLabel fontSize="sm">Серия</FormLabel>
            <NumberInput
              min={1}
              value={draft.number}
              onChange={(_, v) => setDraft({ ...draft, number: v || 1 })}
            >
              <NumberInputField />
            </NumberInput>
          </FormControl>
          <FormControl isInvalid={!!err.fields.name} gridColumn={{ base: 'span 2', md: 'auto' }}>
            <FormLabel fontSize="sm">Название</FormLabel>
            <Input value={draft.name} onChange={(e) => setDraft({ ...draft, name: e.target.value })} />
          </FormControl>
          <FormControl isInvalid={!!err.fields.duration_sec}>
            <FormLabel fontSize="sm">Минут</FormLabel>
            <NumberInput
              min={1}
              value={Math.round((draft.duration_sec ?? 0) / 60)}
              onChange={(_, v) => setDraft({ ...draft, duration_sec: (v || 0) * 60 })}
            >
              <NumberInputField />
            </NumberInput>
          </FormControl>
          <FormControl isInvalid={!!err.fields.media}>
            <FormLabel fontSize="sm">Видеофайл</FormLabel>
            <Input
              placeholder="series-01.mp4"
              value={draft.media ?? ''}
              onChange={(e) => setDraft({ ...draft, media: e.target.value })}
            />
          </FormControl>
          <Button type="submit" isLoading={s.isLoading}>
            Добавить
          </Button>
        </Grid>
        {(Object.values(err.fields)[0] || err.general) && (
          <Text color="red.300" fontSize="sm" mt={2}>
            {Object.values(err.fields)[0] ?? err.general}
          </Text>
        )}
      </Box>
    </Box>
  );
}

function PosterUpload({ t }: { t: Title }) {
  const [upload, u] = useUploadPosterMutation();
  const [remove, r] = useDeletePosterMutation();
  const input = useRef<HTMLInputElement>(null);
  const toast = useToast();
  const pick = async (file: File | undefined) => {
    if (!file) return;
    if (file.size > 3 * 1024 * 1024) {
      toast({ status: 'error', title: 'Файл больше 3 МБ' });
      return;
    }
    try {
      await upload({ id: t.id, file }).unwrap();
      toast({ status: 'success', title: 'Постер загружен' });
    } catch (x) {
      const p = asProblem(x as never);
      toast({ status: 'error', title: p?.errors?.poster ?? p?.title ?? 'Не удалось загрузить' });
    } finally {
      if (input.current) input.current.value = '';
    }
  };
  return (
    <Stack spacing={2}>
      <input
        ref={input}
        type="file"
        accept="image/jpeg,image/png,image/webp"
        hidden
        onChange={(e) => pick(e.target.files?.[0])}
        aria-label="Файл постера"
      />
      <Button size="sm" variant="outline" onClick={() => input.current?.click()} isLoading={u.isLoading}>
        {t.poster_url ? 'Заменить постер' : 'Загрузить постер'}
      </Button>
      {t.poster_url && (
        <Button
          size="sm"
          variant="ghost"
          colorScheme="red"
          onClick={() => remove(t.id)}
          isLoading={r.isLoading}
        >
          Убрать постер
        </Button>
      )}
      <Text fontSize="xs" color="fg.subtle">
        JPEG, PNG или WebP до 3 МБ, лучше вертикальный 2:3. Без постера карточка покажет заглушку цвета ниже.
      </Text>
    </Stack>
  );
}

function WithdrawDialog({ t, isOpen, onClose }: { t: Title; isOpen: boolean; onClose: () => void }) {
  const [reason, setReason] = useState('');
  const [withdraw, w] = useWithdrawTitleMutation();
  const err = useFormErrors();
  const conflict = useConflictToast();
  const go = async () => {
    err.clear();
    try {
      await withdraw({ id: t.id, revision: t.revision, reason }).unwrap();
      onClose();
    } catch (x) {
      if (!conflict(x)) err.take(x);
    }
  };
  return (
    <Modal isOpen={isOpen} onClose={onClose} isCentered>
      <ModalOverlay />
      <ModalContent bg="bg.panel">
        <ModalHeader>Снять «{t.name}» с показа?</ModalHeader>
        <ModalBody>
          <Stack spacing={4}>
            <Text color="fg.muted" fontSize="sm">
              Тайтл исчезнет с витрины, начать просмотр станет нельзя — даже тем, кто его купил: им будет
              показана причина. Платежи и история сохранятся.
            </Text>
            <FormControl isInvalid={!!err.fields.reason}>
              <FormLabel>Причина</FormLabel>
              <Textarea
                value={reason}
                onChange={(e) => setReason(e.target.value)}
                placeholder="Например: истёк срок лицензии"
              />
              <FormErrorMessage>{err.fields.reason}</FormErrorMessage>
            </FormControl>
            {err.general && <Text color="red.300">{err.general}</Text>}
          </Stack>
        </ModalBody>
        <ModalFooter gap={2}>
          <Button variant="ghost" colorScheme="gray" onClick={onClose}>
            Отмена
          </Button>
          <Button colorScheme="red" onClick={go} isLoading={w.isLoading}>
            Снять с показа
          </Button>
        </ModalFooter>
      </ModalContent>
    </Modal>
  );
}

export default function AdminTitleEditor() {
  const { id } = useParams();
  const isNew = !id;
  const { data: t, error, isLoading, refetch } = useTitleQuery(id ?? '', { skip: isNew });
  const { data: genres } = useGenresQuery();
  const [f, setF] = useState<TitleFields>(blank);
  const [create, c] = useCreateTitleMutation();
  const [edit, e] = useEditTitleMutation();
  const [publish, p] = usePublishTitleMutation();
  const [del] = useDeleteTitleMutation();
  const withdraw = useDisclosure();
  const err = useFormErrors();
  const conflict = useConflictToast();
  const toast = useToast();
  const nav = useNavigate();

  useEffect(() => {
    if (t) setF(fromTitle(t));
  }, [t]);

  if (!isNew && isLoading) return <Loading />;
  if (!isNew && (error || !t)) return <ErrorBox error={error} onRetry={refetch} />;

  const set = <K extends keyof TitleFields>(k: K, v: TitleFields[K]) => setF((x) => ({ ...x, [k]: v }));
  const dirty = !t || JSON.stringify(fromTitle(t)) !== JSON.stringify(f);

  const submit = async (ev: FormEvent) => {
    ev.preventDefault();
    err.clear();
    try {
      if (isNew) {
        const r = await create(f).unwrap();
        toast({ status: 'success', title: 'Черновик создан' });
        nav(`/admin/titles/${r.id}`, { replace: true });
      } else if (t) {
        await edit({ id: t.id, revision: t.revision, ...f }).unwrap();
        toast({
          status: 'success',
          title: t.status === 'published' ? 'Изменения уже на витрине' : 'Сохранено',
        });
      }
    } catch (x) {
      if (conflict(x)) refetch();
      else err.take(x);
    }
  };

  const doPublish = async () => {
    if (!t) return;
    try {
      await publish({ id: t.id, revision: t.revision }).unwrap();
      toast({
        status: 'success',
        title: 'Опубликовано',
        description: 'Тайтл появится у зрителей в течение пары секунд.',
      });
    } catch (x) {
      if (!conflict(x)) err.take(x);
      else refetch();
    }
  };

  const allGenres = genres?.items.map((g) => g.name) ?? [];
  const [label, color] = t ? statusBadge[t.status] : ['новый', 'gray'];
  return (
    <Box>
      <Flex justify="space-between" align="start" mb={6} gap={4} wrap="wrap">
        <Box>
          <HStack mb={1}>
            <Badge colorScheme={color}>{label}</Badge>
            {t && (
              <Text fontSize="xs" color="fg.subtle">
                ревизия {t.revision}
              </Text>
            )}
          </HStack>
          <Heading size="lg">{isNew ? 'Новый тайтл' : t?.name}</Heading>
        </Box>
        {t && (
          <HStack>
            {t.status !== 'published' && (
              <Button
                onClick={doPublish}
                isLoading={p.isLoading}
                isDisabled={dirty}
                title={dirty ? 'Сначала сохраните изменения' : undefined}
              >
                {t.status === 'withdrawn' ? 'Вернуть на витрину' : 'Опубликовать'}
              </Button>
            )}
            {t.status === 'published' && (
              <Button variant="outline" colorScheme="red" onClick={withdraw.onOpen}>
                Снять с показа
              </Button>
            )}
            {t.status === 'draft' && (
              <IconButton
                aria-label="Удалить черновик"
                icon={<FiTrash2 />}
                variant="ghost"
                colorScheme="red"
                onClick={async () => {
                  await del(t.id).unwrap();
                  nav('/admin/titles');
                }}
              />
            )}
          </HStack>
        )}
      </Flex>
      {t?.status === 'withdrawn' && t.withdraw_reason && (
        <Alert status="warning" borderRadius="lg" mb={6}>
          <AlertIcon />
          <AlertDescription>Снят с показа: {t.withdraw_reason}</AlertDescription>
        </Alert>
      )}
      {err.general && (
        <Alert status="error" borderRadius="lg" mb={6}>
          <AlertIcon />
          <AlertDescription>{err.general}</AlertDescription>
        </Alert>
      )}
      <Grid templateColumns={{ base: '1fr', lg: '1fr 240px' }} gap={8}>
        <Stack as="form" id="title-form" spacing={5} onSubmit={submit}>
          <FormControl>
            <FormLabel>Тип</FormLabel>
            <RadioGroup
              value={f.kind}
              onChange={(v) => set('kind', v as TitleFields['kind'])}
              isDisabled={!isNew}
            >
              <HStack spacing={6}>
                <Radio value="film" colorScheme="amber">
                  Фильм
                </Radio>
                <Radio value="series" colorScheme="amber">
                  Сериал
                </Radio>
              </HStack>
            </RadioGroup>
            {!isNew && <FormHelperText>Тип после создания не меняется.</FormHelperText>}
          </FormControl>
          <SimpleGrid columns={{ base: 1, md: 2 }} spacing={4}>
            <FormControl isRequired isInvalid={!!err.fields.name}>
              <FormLabel>Название</FormLabel>
              <Input value={f.name} onChange={(x) => set('name', x.target.value)} />
              <FormErrorMessage>{err.fields.name}</FormErrorMessage>
            </FormControl>
            <FormControl isInvalid={!!err.fields.original_name}>
              <FormLabel>Оригинальное название</FormLabel>
              <Input value={f.original_name} onChange={(x) => set('original_name', x.target.value)} />
              <FormErrorMessage>{err.fields.original_name}</FormErrorMessage>
            </FormControl>
          </SimpleGrid>
          <FormControl isRequired isInvalid={!!err.fields.description}>
            <FormLabel>Описание</FormLabel>
            <Textarea rows={5} value={f.description} onChange={(x) => set('description', x.target.value)} />
            <FormErrorMessage>{err.fields.description}</FormErrorMessage>
          </FormControl>
          <SimpleGrid columns={{ base: 2, md: 3 }} spacing={4}>
            <FormControl isInvalid={!!err.fields.year}>
              <FormLabel>Год</FormLabel>
              <NumberInput value={f.year} min={1895} max={2100} onChange={(_, v) => set('year', v || 0)}>
                <NumberInputField />
              </NumberInput>
              <FormErrorMessage>{err.fields.year}</FormErrorMessage>
            </FormControl>
            <FormControl isInvalid={!!err.fields.age_rating}>
              <FormLabel>Возраст</FormLabel>
              <Select value={f.age_rating} onChange={(x) => set('age_rating', Number(x.target.value))}>
                {[0, 6, 12, 16, 18].map((a) => (
                  <option key={a} value={a}>
                    {a}+
                  </option>
                ))}
              </Select>
              <FormErrorMessage>{err.fields.age_rating}</FormErrorMessage>
            </FormControl>
            {f.kind === 'film' && (
              <FormControl isInvalid={!!err.fields.duration_sec}>
                <FormLabel>Длительность, мин</FormLabel>
                <NumberInput
                  value={Math.round(f.duration_sec / 60)}
                  min={1}
                  onChange={(_, v) => set('duration_sec', (v || 0) * 60)}
                >
                  <NumberInputField />
                </NumberInput>
                <FormErrorMessage>{err.fields.duration_sec}</FormErrorMessage>
              </FormControl>
            )}
          </SimpleGrid>
          {f.kind === 'film' && (
            <FormControl isInvalid={!!err.fields.media}>
              <FormLabel>Видеофайл</FormLabel>
              <Input
                fontFamily="mono"
                placeholder="film-name.mp4"
                value={f.media}
                onChange={(x) => set('media', x.target.value)}
              />
              {err.fields.media ? (
                <FormErrorMessage>{err.fields.media}</FormErrorMessage>
              ) : (
                <FormHelperText>
                  Имя файла в папке deploy/media. Пока файла нет, зритель увидит демо-ролик.
                </FormHelperText>
              )}
            </FormControl>
          )}
          <FormControl isInvalid={!!err.fields.genres}>
            <FormLabel>Жанры</FormLabel>
            <Wrap spacing={3}>
              {allGenres.map((g) => (
                <WrapItem key={g}>
                  <Checkbox
                    isChecked={f.genres.includes(g)}
                    onChange={(x) =>
                      set('genres', x.target.checked ? [...f.genres, g] : f.genres.filter((y) => y !== g))
                    }
                  >
                    {g}
                  </Checkbox>
                </WrapItem>
              ))}
            </Wrap>
            <FormErrorMessage>{err.fields.genres}</FormErrorMessage>
          </FormControl>
          <Box p={4} bg="bg.panel" borderRadius="xl" border="1px solid" borderColor="border">
            <Text fontWeight={600} mb={3}>
              Доступ
            </Text>
            <Stack spacing={4}>
              <FormControl display="flex" alignItems="center" gap={3}>
                <Switch
                  id="sub"
                  isChecked={f.in_subscription}
                  onChange={(x) => set('in_subscription', x.target.checked)}
                />
                <FormLabel htmlFor="sub" m={0}>
                  Входит в подписку
                </FormLabel>
              </FormControl>
              {f.kind === 'film' ? (
                <FormControl isInvalid={!!err.fields.price_kopecks}>
                  <FormLabel>Цена покупки, ₽ (0 — не продаётся)</FormLabel>
                  <NumberInput
                    maxW="200px"
                    min={0}
                    value={f.price_kopecks / 100}
                    onChange={(_, v) => set('price_kopecks', Math.round((v || 0) * 100))}
                  >
                    <NumberInputField />
                  </NumberInput>
                  <FormErrorMessage>{err.fields.price_kopecks}</FormErrorMessage>
                </FormControl>
              ) : (
                <Text fontSize="sm" color="fg.subtle">
                  Сериалы продаются только по подписке.
                </Text>
              )}
              {err.fields.access && (
                <Text color="red.300" fontSize="sm">
                  {err.fields.access}
                </Text>
              )}
            </Stack>
          </Box>
          <HStack>
            <Button type="submit" isLoading={c.isLoading || e.isLoading} isDisabled={!dirty}>
              {isNew ? 'Создать черновик' : 'Сохранить'}
            </Button>
            {!isNew && dirty && t && (
              <Button variant="ghost" colorScheme="gray" onClick={() => setF(fromTitle(t))}>
                Отменить изменения
              </Button>
            )}
          </HStack>
        </Stack>
        <Stack spacing={4}>
          <Poster
            name={f.name || 'Название'}
            hue={f.poster_hue}
            src={t?.poster_url}
            age={f.age_rating}
            kind={f.kind}
            year={f.year}
          />
          {t ? (
            <PosterUpload t={t} />
          ) : (
            <Text fontSize="sm" color="fg.subtle">
              Постер можно загрузить после создания черновика.
            </Text>
          )}
          <FormControl>
            <FormLabel fontSize="sm">Цвет заглушки</FormLabel>
            <Slider
              min={0}
              max={359}
              value={f.poster_hue}
              onChange={(v) => set('poster_hue', v)}
              aria-label="Оттенок обложки"
            >
              <SliderTrack bg="linear-gradient(90deg, hsl(0 60% 45%), hsl(60 60% 45%), hsl(120 60% 45%), hsl(180 60% 45%), hsl(240 60% 45%), hsl(300 60% 45%), hsl(359 60% 45%))">
                <SliderFilledTrack bg="transparent" />
              </SliderTrack>
              <SliderThumb />
            </Slider>
          </FormControl>
        </Stack>
      </Grid>
      {t && t.kind === 'series' && <Episodes t={t} />}
      {t && <WithdrawDialog t={t} isOpen={withdraw.isOpen} onClose={withdraw.onClose} />}
    </Box>
  );
}
