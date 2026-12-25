export type Role = 'viewer' | 'admin';
export type Kind = 'film' | 'series';
export type Status = 'draft' | 'published' | 'withdrawn';

export interface Me {
  id: string;
  email: string;
  display_name: string;
  birth_date: string | null;
  role: Role;
  created_at: string;
  revision: number;
}

export interface Episode {
  id: string;
  season: number;
  number: number;
  name: string;
  duration_sec: number;
  media?: string;
}

export interface Title {
  id: string;
  kind: Kind;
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
  poster_url?: string;
  media?: string;
  status: Status;
  withdraw_reason?: string;
  published_at: string | null;
  updated_at: string;
  revision: number;
  episode_count: number;
  episodes?: Episode[];
}

/** Короткая ссылка на тайтл из реплики playback. */
export interface TitleRef {
  id: string;
  name: string;
  kind: Kind;
  year: number;
  age_rating: number;
  poster_hue: number;
  poster_url?: string;
  available: boolean;
}

export interface Page<T> {
  items: T[];
  next_cursor?: string;
}

export interface Progress {
  title_id: string;
  episode_id?: string;
  position_sec: number;
  duration_sec: number;
  finished: boolean;
  updated_at: string;
}

export interface Plan {
  id: string;
  name: string;
  period_days: number;
  price_kopecks: number;
}

export type OrderStatus = 'charging' | 'failed' | 'completed' | 'refunding' | 'refunded';

export interface Order {
  id: string;
  kind: 'subscription' | 'purchase';
  plan_id?: string;
  title_id?: string;
  title_name?: string;
  amount_kopecks: number;
  status: OrderStatus;
  failure?: string;
  card_last4: string;
  created_at: string;
  updated_at: string;
  user_id?: string;
}

export interface Subscription {
  id: string;
  plan_id: string;
  plan_name: string;
  started_at: string;
  current_period_end: string;
  cancel_at_period_end: boolean;
}

export interface Purchase {
  title_id: string;
  title_name: string;
  purchased_at: string;
  amount_kopecks: number;
}

export interface Offer {
  known: boolean;
  owned: boolean;
  subscription_active: boolean;
  in_subscription: boolean;
  price_kopecks: number;
  can_watch: boolean;
  via?: 'subscription' | 'purchase';
  valid_until?: string;
}
