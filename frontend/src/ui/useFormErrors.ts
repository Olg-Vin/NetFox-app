import { useCallback, useState } from 'react';
import { asProblem, type Problem } from '@/core/problem';

/** Ошибки по полям из problem+json (`errors`) и общая ошибка формы. */
export function useFormErrors() {
  const [fields, setFields] = useState<Record<string, string>>({});
  const [general, setGeneral] = useState<string>('');
  const take = useCallback((err: unknown): Problem | null => {
    const p = asProblem(err as Parameters<typeof asProblem>[0]);
    setFields(p?.errors ?? {});
    setGeneral(p && !p.errors ? (p.detail ? `${p.title}. ${p.detail}` : p.title) : '');
    return p;
  }, []);
  const clear = useCallback(() => {
    setFields({});
    setGeneral('');
  }, []);
  return { fields, general, take, clear };
}
