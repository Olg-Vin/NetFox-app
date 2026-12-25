import { api } from '@/core/api';
import type { Episode, Page, Title } from '@/core/types';
import { toQuery } from '@/modules/catalog/api';

export interface TitleFields {
  kind: 'film' | 'series';
  name: string;
  original_name: string;
  year: number;
  description: string;
  age_rating: number;
  genres: string[];
  duration_sec: number;
  in_subscription: boolean;
  price_kopecks: number;
  poster_hue: number;
  media: string;
}

// Любое изменение тайтла в админке задевает витрину: инвалидируем и её.
const touched = (id: string) => [
  { type: 'Title' as const, id },
  'AdminTitles' as const,
  'Titles' as const,
  'Genres' as const,
];

const adminApi = api.injectEndpoints({
  endpoints: (b) => ({
    adminTitles: b.query<Page<Title>, { q?: string; status?: string; cursor?: string }>({
      query: (f) => `/admin/titles?${toQuery({ ...f, limit: 50 })}`,
      providesTags: ['AdminTitles'],
    }),
    createTitle: b.mutation<Title, TitleFields>({
      query: (body) => ({ url: '/admin/titles', method: 'POST', body }),
      invalidatesTags: ['AdminTitles'],
    }),
    editTitle: b.mutation<Title, { id: string; revision: number } & TitleFields>({
      query: ({ id, ...body }) => ({ url: `/admin/titles/${id}`, method: 'PUT', body }),
      invalidatesTags: (_r, _e, a) => touched(a.id),
    }),
    publishTitle: b.mutation<Title, { id: string; revision: number }>({
      query: ({ id, revision }) => ({
        url: `/admin/titles/${id}/publish`,
        method: 'POST',
        body: { revision },
      }),
      invalidatesTags: (_r, _e, a) => touched(a.id),
    }),
    withdrawTitle: b.mutation<Title, { id: string; revision: number; reason: string }>({
      query: ({ id, ...body }) => ({ url: `/admin/titles/${id}/withdraw`, method: 'POST', body }),
      invalidatesTags: (_r, _e, a) => touched(a.id),
    }),
    deleteTitle: b.mutation<void, string>({
      query: (id) => ({ url: `/admin/titles/${id}`, method: 'DELETE' }),
      invalidatesTags: ['AdminTitles'],
    }),
    saveEpisode: b.mutation<Episode, { titleId: string } & Partial<Episode>>({
      query: ({ titleId, ...body }) => ({ url: `/admin/titles/${titleId}/episodes`, method: 'PUT', body }),
      invalidatesTags: (_r, _e, a) => touched(a.titleId),
    }),
    uploadPoster: b.mutation<Title, { id: string; file: File }>({
      query: ({ id, file }) => ({ url: `/admin/titles/${id}/poster`, method: 'PUT', body: file }),
      invalidatesTags: (_r, _e, a) => touched(a.id),
    }),
    deletePoster: b.mutation<Title, string>({
      query: (id) => ({ url: `/admin/titles/${id}/poster`, method: 'DELETE' }),
      invalidatesTags: (_r, _e, id) => touched(id),
    }),
    deleteEpisode: b.mutation<void, { titleId: string; id: string }>({
      query: ({ titleId, id }) => ({ url: `/admin/titles/${titleId}/episodes/${id}`, method: 'DELETE' }),
      invalidatesTags: (_r, _e, a) => touched(a.titleId),
    }),
  }),
});

export const {
  useAdminTitlesQuery,
  useCreateTitleMutation,
  useEditTitleMutation,
  usePublishTitleMutation,
  useWithdrawTitleMutation,
  useDeleteTitleMutation,
  useSaveEpisodeMutation,
  useDeleteEpisodeMutation,
  useUploadPosterMutation,
  useDeletePosterMutation,
} = adminApi;
