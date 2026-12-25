import { api } from '@/core/api';
import type { Page, Title } from '@/core/types';

export interface Filter {
  q?: string;
  kind?: string;
  genre?: string;
  access?: string;
  sort?: string;
}

export const toQuery = (f: Filter & { cursor?: string; limit?: number; status?: string }) => {
  const p = new URLSearchParams();
  Object.entries(f).forEach(([k, v]) => {
    if (v !== undefined && v !== '') p.set(k, String(v));
  });
  return p.toString();
};

const catalogApi = api.injectEndpoints({
  endpoints: (b) => ({
    // Каждая страница витрины — отдельная запись кэша по своему курсору;
    // лента склеивается из них в компоненте (см. CatalogGrid).
    browse: b.query<Page<Title>, Filter & { cursor?: string }>({
      query: (f) => `/titles?${toQuery({ ...f, limit: 24 })}`,
      providesTags: ['Titles'],
      keepUnusedDataFor: 300,
    }),
    title: b.query<Title, string>({
      query: (id) => `/titles/${id}`,
      providesTags: (_r, _e, id) => [{ type: 'Title', id }],
    }),
    genres: b.query<{ items: { name: string; count: number }[] }, void>({
      query: () => '/genres',
      providesTags: ['Genres'],
    }),
  }),
});

export const { useBrowseQuery, useTitleQuery, useGenresQuery } = catalogApi;
