import { Badge, Box, Button, Center, Flex, Heading, HStack, IconButton, Stack, Text } from '@chakra-ui/react';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { FiArrowLeft, FiSkipForward } from 'react-icons/fi';
import { Link, useNavigate, useParams, useSearchParams } from 'react-router-dom';
import { useDispatch } from 'react-redux';
import { api } from '@/core/api';
import { asProblem } from '@/core/problem';
import type { Episode } from '@/core/types';
import { useTitleQuery } from '@/modules/catalog/api';
import {
  useSaveProgressMutation,
  useStartMutation,
  type ProgressIn,
  type StartResult,
} from '@/modules/player/api';
import { Loading } from '@/ui/states';

const PING_MS = 10_000;

/**
 * Пинг уходит каждые 10 секунд воспроизведения, на паузе, перемотке и уходе со
 * страницы. client_ms — время устройства: сервер принимает пинг, только если
 * он новее сохранённого, поэтому запоздавший запрос не откатит позицию.
 * При закрытии вкладки используется fetch(keepalive) — обычный запрос
 * браузер может оборвать (TRADEOFFS F-6).
 */
function useProgressReporter(titleId: string, episode: Episode | undefined, total: number) {
  const [save] = useSaveProgressMutation();
  const video = useRef<HTMLVideoElement | null>(null);
  const last = useRef(-1);
  const build = useCallback((): ProgressIn | null => {
    const v = video.current;
    // Пока поток не загружен (или плеер уже размонтирован), отправлять нечего.
    if (!v || !total || v.readyState === 0 || !Number.isFinite(v.currentTime)) return null;
    // Демо-ролик короче настоящего фильма: позиция масштабируется на заявленную длительность.
    const scale = v.duration && total ? total / v.duration : 1;
    return {
      title_id: titleId,
      episode_id: episode?.id,
      position_sec: Math.round(v.currentTime * scale),
      duration_sec: total,
      client_ms: Date.now(),
    };
  }, [titleId, episode?.id, total]);
  const report = useCallback(() => {
    const b = build();
    if (!b || b.position_sec === last.current) return;
    last.current = b.position_sec;
    save(b);
  }, [build, save]);
  useEffect(() => {
    const t = setInterval(() => {
      if (video.current && !video.current.paused) report();
    }, PING_MS);
    const beacon = () => {
      const b = build();
      if (!b) return;
      fetch('/api/playback/progress', {
        method: 'PUT',
        keepalive: true,
        credentials: 'same-origin',
        headers: { 'Content-Type': 'application/json', 'X-Plenka-Client': 'web/1' },
        body: JSON.stringify(b),
      }).catch(() => undefined);
    };
    const onHide = () => document.visibilityState === 'hidden' && beacon();
    window.addEventListener('pagehide', beacon);
    document.addEventListener('visibilitychange', onHide);
    return () => {
      clearInterval(t);
      window.removeEventListener('pagehide', beacon);
      document.removeEventListener('visibilitychange', onHide);
      report();
    };
  }, [build, report]);
  return { video, report };
}

function Blocked({ code, titleId, text }: { code: string; titleId: string; text: string }) {
  const nav = useNavigate();
  return (
    <Center minH="100vh" bg="black" px={6}>
      <Stack spacing={5} textAlign="center" maxW="md" align="center">
        <Heading size="md">{text}</Heading>
        <HStack>
          {code === 'not_entitled' && (
            <Button as={Link} to={`/title/${titleId}`}>
              Варианты доступа
            </Button>
          )}
          {code === 'forbidden' && (
            <Button as={Link} to="/cabinet">
              Открыть кабинет
            </Button>
          )}
          <Button variant="outline" colorScheme="gray" onClick={() => nav(-1)}>
            Назад
          </Button>
        </HStack>
      </Stack>
    </Center>
  );
}

export default function PlayerPage() {
  const { id = '' } = useParams();
  const [sp, setSp] = useSearchParams();
  const ep = sp.get('ep') ?? undefined;
  const { data: title } = useTitleQuery(id);
  const [start, { error }] = useStartMutation();
  const [session, setSession] = useState<StartResult | null>(null);
  const [ended, setEnded] = useState(false);
  const dispatch = useDispatch();

  useEffect(() => {
    let live = true;
    setSession(null);
    setEnded(false);
    start({ title_id: id, episode_id: ep })
      .unwrap()
      .then((s) => live && setSession(s))
      .catch(() => undefined);
    return () => {
      live = false;
      // Вышли из плеера — «Продолжить просмотр» и карточка должны обновиться.
      dispatch(api.util.invalidateTags(['Continue', { type: 'Progress', id }]));
    };
  }, [id, ep, start, dispatch]);

  const total = session?.episode?.duration_sec ?? session?.duration_sec ?? 0;
  const { video, report } = useProgressReporter(id, session?.episode, total);

  const next = useMemo(() => {
    const es = title?.episodes;
    const cur = session?.episode;
    if (!es || !cur) return undefined;
    const i = es.findIndex((e) => e.id === cur.id);
    return i >= 0 ? es[i + 1] : undefined;
  }, [title, session]);

  const p = asProblem(error);
  if (p) {
    const text =
      p.code === 'not_entitled'
        ? 'Этот фильм не входит в вашу подписку и не куплен'
        : p.code === 'forbidden'
          ? p.title
          : p.code === 'not_available'
            ? 'Фильм снят с показа'
            : p.code === 'access_unavailable'
              ? 'Не удалось проверить доступ — сервис оплаты недоступен. Попробуйте через минуту.'
              : p.title;
    return <Blocked code={p.code} titleId={id} text={text} />;
  }
  if (!session)
    return (
      <Box bg="black" minH="100vh">
        <Loading label="Готовим поток…" />
      </Box>
    );

  return (
    <Box position="relative" bg="black" minH="100vh" role="region" aria-label="Плеер">
      <Flex
        position="absolute"
        top={0}
        left={0}
        right={0}
        zIndex={2}
        p={4}
        align="center"
        gap={3}
        bgGradient="linear(to-b, blackAlpha.800, transparent)"
      >
        <IconButton
          as={Link}
          to={`/title/${id}`}
          aria-label="Назад к фильму"
          icon={<FiArrowLeft />}
          variant="ghost"
          colorScheme="whiteAlpha"
        />
        <Box>
          <Text fontWeight={600}>{title?.name}</Text>
          {session.episode && (
            <Text fontSize="sm" color="fg.muted">
              {session.episode.season} сезон, {session.episode.number} серия · {session.episode.name}
            </Text>
          )}
        </Box>
        {session.demo && (
          <Badge
            ml="auto"
            colorScheme="orange"
            variant="solid"
            px={3}
            py={1}
            borderRadius="md"
            textTransform="none"
            fontSize="sm"
            title="Файл фильма ещё не загружен на сервер (download_films.bat) — играет тестовый ролик"
          >
            Демо-ролик: видео этого тайтла ещё не загружено
          </Badge>
        )}
      </Flex>
      <Center minH="100vh">
        <video
          ref={video}
          key={session.stream_url}
          src={session.stream_url}
          controls
          autoPlay
          playsInline
          style={{ width: '100%', maxHeight: '100vh', background: '#000' }}
          onLoadedMetadata={(e) => {
            const v = e.currentTarget;
            const scale = total && v.duration ? v.duration / total : 1;
            if (session.resume_at_sec > 0) v.currentTime = session.resume_at_sec * scale;
          }}
          onPause={report}
          onSeeked={report}
          onEnded={() => {
            report();
            setEnded(true);
          }}
        />
      </Center>
      {ended && (
        <Center position="absolute" inset={0} bg="blackAlpha.800" zIndex={3}>
          <Stack align="center" spacing={4} textAlign="center" px={6}>
            {next ? (
              <>
                <Text color="fg.muted">Дальше</Text>
                <Heading size="md">
                  {next.season}×{next.number} · {next.name}
                </Heading>
                <Button leftIcon={<FiSkipForward />} onClick={() => setSp({ ep: next.id })}>
                  Следующая серия
                </Button>
              </>
            ) : (
              <>
                <Heading size="md">Просмотр завершён</Heading>
                <Button as={Link} to="/">
                  На витрину
                </Button>
              </>
            )}
          </Stack>
        </Center>
      )}
    </Box>
  );
}
