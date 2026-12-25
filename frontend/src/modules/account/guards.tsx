import type { ReactNode } from 'react';
import { Navigate, useLocation } from 'react-router-dom';
import type { Role } from '@/core/types';
import { useMeQuery } from '@/modules/account/api';
import { FullPageMessage, Loading } from '@/ui/states';

/**
 * Охрана маршрутов — только про удобство: настоящую проверку делают сервисы
 * по подписанной gateway личности. Если подменить роль в клиенте,
 * админка откроется пустой, а каждый запрос вернёт 403.
 */
export function RequireAuth({ children, role }: { children: ReactNode; role?: Role }) {
  const { data: me, isLoading } = useMeQuery();
  const loc = useLocation();
  if (isLoading) return <Loading label="Проверяем вход…" />;
  if (!me) return <Navigate to="/login" replace state={{ from: loc.pathname + loc.search }} />;
  if (role && me.role !== role)
    return (
      <FullPageMessage
        code="403"
        title="Нет доступа"
        text="Этот раздел доступен только администраторам каталога."
      />
    );
  return <>{children}</>;
}

export function GuestOnly({ children }: { children: ReactNode }) {
  const { data: me, isLoading } = useMeQuery();
  if (isLoading) return <Loading />;
  if (me) return <Navigate to="/" replace />;
  return <>{children}</>;
}
