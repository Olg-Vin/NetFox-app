import type { FetchBaseQueryError } from '@reduxjs/toolkit/query';
import type { SerializedError } from '@reduxjs/toolkit';

/** Ответ об ошибке в формате RFC 7807, как его отдают все сервисы NetFox. */
export interface Problem {
  status: number;
  code: string;
  title: string;
  detail?: string;
  errors?: Record<string, string>;
  trace_id?: string;
}

export function asProblem(err: FetchBaseQueryError | SerializedError | undefined): Problem | null {
  if (!err) return null;
  if ('status' in err) {
    if (typeof err.status === 'number' && err.data && typeof err.data === 'object' && 'code' in err.data) {
      return err.data as Problem;
    }
    if (err.status === 'FETCH_ERROR') {
      return { status: 0, code: 'offline', title: 'Нет связи с сервером. Проверьте интернет.' };
    }
    if (err.status === 'TIMEOUT_ERROR') {
      return { status: 0, code: 'timeout', title: 'Сервер долго не отвечает. Попробуйте ещё раз.' };
    }
    return { status: Number(err.status) || 0, code: 'unknown', title: 'Что-то пошло не так.' };
  }
  return { status: 0, code: 'client', title: err.message ?? 'Ошибка приложения' };
}

export function problemText(err: Parameters<typeof asProblem>[0]): string {
  const p = asProblem(err);
  if (!p) return '';
  return p.detail ? `${p.title}. ${p.detail}` : p.title;
}
