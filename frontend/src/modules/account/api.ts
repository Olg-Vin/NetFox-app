import { api } from '@/core/api';
import type { Me } from '@/core/types';

export interface Device {
  id: string;
  user_agent: string;
  ip: string;
  created_at: string;
  last_seen_at: string;
  current: boolean;
}

export interface RegisterIn {
  email: string;
  password: string;
  display_name: string;
  birth_date: string;
}

const accountApi = api.injectEndpoints({
  endpoints: (b) => ({
    // Гость — не ошибка: /auth/session отвечает 200 {user: null}.
    // Состояние входа целиком живёт в кэше этого запроса.
    me: b.query<Me | null, void>({
      query: () => '/auth/session',
      transformResponse: (r: { user: Me | null }) => r.user,
      providesTags: ['Me'],
    }),
    login: b.mutation<Me, { email: string; password: string }>({
      query: (body) => ({ url: '/auth/login', method: 'POST', body }),
      // Сменился пользователь — весь персональный кэш недействителен.
      async onQueryStarted(_a, { dispatch, queryFulfilled }) {
        // Ошибку показывает форма; здесь важен только успех.
        if (
          await queryFulfilled.then(
            () => true,
            () => false,
          )
        )
          dispatch(api.util.resetApiState());
      },
    }),
    register: b.mutation<Me, RegisterIn>({
      query: (body) => ({ url: '/auth/register', method: 'POST', body }),
      async onQueryStarted(_a, { dispatch, queryFulfilled }) {
        // Ошибку показывает форма; здесь важен только успех.
        if (
          await queryFulfilled.then(
            () => true,
            () => false,
          )
        )
          dispatch(api.util.resetApiState());
      },
    }),
    logout: b.mutation<void, void>({
      query: () => ({ url: '/auth/logout', method: 'POST' }),
      async onQueryStarted(_a, { dispatch, queryFulfilled }) {
        // Даже если сервер не ответил, локально выходим: кэш чужих данных не нужен.
        await queryFulfilled.catch(() => undefined);
        dispatch(api.util.resetApiState());
      },
    }),
    updateMe: b.mutation<Me, { display_name: string; birth_date: string; revision: number }>({
      query: (body) => ({ url: '/me', method: 'PATCH', body }),
      invalidatesTags: ['Me', 'Titles'],
    }),
    changePassword: b.mutation<void, { current_password: string; new_password: string }>({
      query: (body) => ({ url: '/me/password', method: 'POST', body }),
      invalidatesTags: ['Devices'],
    }),
    devices: b.query<{ items: Device[] }, void>({ query: () => '/me/devices', providesTags: ['Devices'] }),
    revokeDevice: b.mutation<void, string>({
      query: (id) => ({ url: `/me/devices/${id}`, method: 'DELETE' }),
      invalidatesTags: ['Devices'],
    }),
  }),
});

export const {
  useMeQuery,
  useLoginMutation,
  useRegisterMutation,
  useLogoutMutation,
  useUpdateMeMutation,
  useChangePasswordMutation,
  useDevicesQuery,
  useRevokeDeviceMutation,
} = accountApi;
