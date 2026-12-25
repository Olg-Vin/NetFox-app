import { api } from '@/core/api';
import type { Episode, Progress, TitleRef } from '@/core/types';

export interface StartResult {
  stream_url: string;
  resume_at_sec: number;
  duration_sec: number;
  via: 'subscription' | 'purchase';
  episode?: Episode;
  expires_at: string;
  demo: boolean;
}

export interface ProgressIn {
  title_id: string;
  episode_id?: string;
  position_sec: number;
  duration_sec: number;
  client_ms: number;
}

type WithTitle<T> = T & { title: TitleRef };

const playerApi = api.injectEndpoints({
  endpoints: (b) => ({
    start: b.mutation<StartResult, { title_id: string; episode_id?: string }>({
      query: (body) => ({ url: '/playback/start', method: 'POST', body }),
      invalidatesTags: ['History'],
    }),
    // Пинг прогресса не инвалидирует кэш на каждом вызове — иначе каждые
    // 10 секунд перезапрашивались бы «Продолжить» и история.
    saveProgress: b.mutation<{ applied: boolean }, ProgressIn>({
      query: (body) => ({ url: '/playback/progress', method: 'PUT', body }),
    }),
    titleState: b.query<{ progress: Progress | null; in_watchlist: boolean }, string>({
      query: (id) => `/playback/titles/${id}`,
      providesTags: (_r, _e, id) => [{ type: 'Progress', id }],
    }),
    continueWatching: b.query<{ items: WithTitle<Progress>[] }, void>({
      query: () => '/playback/continue',
      providesTags: ['Continue'],
    }),
    history: b.query<
      {
        items: WithTitle<{
          id: string;
          title_id: string;
          episode_id?: string;
          via: string;
          started_at: string;
        }>[];
        next: { before?: string; before_id?: string };
      },
      { before?: string; before_id?: string }
    >({
      query: (c) =>
        `/playback/history${c.before ? `?before=${encodeURIComponent(c.before)}&before_id=${c.before_id}` : ''}`,
      providesTags: ['History'],
    }),
    watchlist: b.query<{ items: WithTitle<{ title_id: string; added_at: string }>[] }, void>({
      query: () => '/playback/watchlist',
      providesTags: ['Watchlist'],
    }),
    setWatch: b.mutation<void, { id: string; on: boolean }>({
      query: ({ id, on }) => ({ url: `/playback/watchlist/${id}`, method: on ? 'PUT' : 'DELETE' }),
      // Оптимистично: звёздочка переключается сразу, при ошибке откатываем.
      async onQueryStarted({ id, on }, { dispatch, queryFulfilled }) {
        const patch = dispatch(
          playerApi.util.updateQueryData('titleState', id, (d) => {
            d.in_watchlist = on;
          }),
        );
        try {
          await queryFulfilled;
        } catch {
          patch.undo();
        }
      },
      invalidatesTags: ['Watchlist'],
    }),
  }),
});

export const {
  useStartMutation,
  useSaveProgressMutation,
  useTitleStateQuery,
  useContinueWatchingQuery,
  useHistoryQuery,
  useWatchlistQuery,
  useSetWatchMutation,
} = playerApi;
