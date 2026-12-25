const rub = new Intl.NumberFormat('ru-RU', { style: 'currency', currency: 'RUB', maximumFractionDigits: 0 });
const rubExact = new Intl.NumberFormat('ru-RU', { style: 'currency', currency: 'RUB' });

/** Деньги хранятся в копейках; целые рубли показываем без ",00". */
export const money = (kopecks: number) =>
  kopecks % 100 === 0 ? rub.format(kopecks / 100) : rubExact.format(kopecks / 100);

export function duration(sec: number): string {
  const h = Math.floor(sec / 3600);
  const m = Math.round((sec % 3600) / 60);
  if (h === 0) return `${m} мин`;
  return m === 0 ? `${h} ч` : `${h} ч ${m} мин`;
}

export function clock(sec: number): string {
  const s = Math.max(0, Math.floor(sec));
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  const ss = String(s % 60).padStart(2, '0');
  return h > 0 ? `${h}:${String(m).padStart(2, '0')}:${ss}` : `${m}:${ss}`;
}

const dateFmt = new Intl.DateTimeFormat('ru-RU', { day: 'numeric', month: 'long', year: 'numeric' });
const dateTimeFmt = new Intl.DateTimeFormat('ru-RU', {
  day: 'numeric',
  month: 'short',
  hour: '2-digit',
  minute: '2-digit',
});
export const date = (iso: string) => dateFmt.format(new Date(iso));
export const dateTime = (iso: string) => dateTimeFmt.format(new Date(iso));

export function plural(n: number, one: string, few: string, many: string): string {
  const m10 = n % 10;
  const m100 = n % 100;
  if (m10 === 1 && m100 !== 11) return one;
  if (m10 >= 2 && m10 <= 4 && (m100 < 12 || m100 > 14)) return few;
  return many;
}

export const kindLabel = (k: 'film' | 'series') => (k === 'film' ? 'Фильм' : 'Сериал');

export const orderStatus: Record<string, [string, string]> = {
  completed: ['оплачен', 'green'],
  failed: ['отклонён', 'red'],
  charging: ['в обработке', 'yellow'],
  refunding: ['возврат', 'orange'],
  refunded: ['возвращён', 'gray'],
};

export const planLabel = (id?: string) => (id === 'year' ? 'год' : 'месяц');
