import { configureStore } from '@reduxjs/toolkit';
import { setupListeners } from '@reduxjs/toolkit/query';
import { api } from '@/core/api';

export const store = configureStore({
  reducer: { [api.reducerPath]: api.reducer },
  middleware: (gdm) => gdm().concat(api.middleware),
});
// Перезапрос при возврате на вкладку: подписка могла закончиться,
// фильм — сняться с показа, пока пользователь был в другой вкладке.
setupListeners(store.dispatch);

export type RootState = ReturnType<typeof store.getState>;
