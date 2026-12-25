import { createApi, fetchBaseQuery } from '@reduxjs/toolkit/query/react';

/**
 * Один базовый API на всё приложение; модули добавляют свои эндпоинты через
 * injectEndpoints, поэтому код модуля грузится вместе с его страницей
 * (ленивые маршруты), а кэш и теги остаются общими.
 *
 * Аутентификация — HttpOnly cookie сессии: JS её не видит и не хранит,
 * поэтому в store нет «токена», а состояние входа — это просто кэш запроса /api/me.
 * Каждый запрос несёт X-Plenka-Client: без него gateway отклоняет
 * изменяющие запросы (защита от CSRF).
 */
export const api = createApi({
  reducerPath: 'api',
  baseQuery: fetchBaseQuery({
    baseUrl: '/api',
    credentials: 'same-origin',
    timeout: 15000,
    prepareHeaders: (h) => {
      h.set('X-Plenka-Client', 'web/1');
      return h;
    },
  }),
  tagTypes: [
    'Me',
    'Devices',
    'Title',
    'Titles',
    'Genres',
    'Progress',
    'Continue',
    'History',
    'Watchlist',
    'Wallet',
    'Offer',
    'AdminTitles',
    'Sales',
  ],
  endpoints: () => ({}),
});

export const newKey = () =>
  typeof crypto !== 'undefined' && 'randomUUID' in crypto
    ? crypto.randomUUID()
    : `${Date.now()}-${Math.random().toString(16).slice(2)}`;
