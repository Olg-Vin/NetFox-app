import { api } from '@/core/api';
import type { Offer, Order, Plan, Purchase, Subscription } from '@/core/types';

export interface CheckoutIn {
  kind: 'subscription' | 'purchase';
  plan_id?: string;
  title_id?: string;
  card_number: string;
  key: string;
}

export interface Revenue {
  total_kopecks: number;
  completed_orders: number;
  refunded_orders: number;
  failed_orders: number;
  active_subscriptions: number;
  days: { day: string; kopecks: number; orders: number }[];
}

const billingApi = api.injectEndpoints({
  endpoints: (b) => ({
    plans: b.query<{ items: Plan[] }, void>({ query: () => '/billing/plans' }),
    // 402 (карта отклонена) возвращает заказ в теле — это результат, а не сбой сети,
    // поэтому оборачиваем вручную и отдаём заказ в data.
    checkout: b.mutation<{ order: Order; httpStatus: number }, CheckoutIn>({
      async queryFn({ key, ...body }, _a, _e, base) {
        const r = await base({
          url: '/billing/checkout',
          method: 'POST',
          body,
          headers: { 'Idempotency-Key': key },
        });
        const status = r.meta?.response?.status ?? 0;
        if (r.error && r.error.status === 402)
          return { data: { order: r.error.data as Order, httpStatus: 402 } };
        if (r.error) return { error: r.error };
        return { data: { order: r.data as Order, httpStatus: status } };
      },
      invalidatesTags: (r) => (r?.order.status === 'completed' ? ['Wallet', 'Offer', 'Titles'] : []),
    }),
    order: b.query<Order, string>({ query: (id) => `/billing/orders/${id}` }),
    wallet: b.query<{ subscription: Subscription | null; purchases: Purchase[]; orders: Order[] }, void>({
      query: () => '/billing/wallet',
      providesTags: ['Wallet'],
    }),
    autoRenew: b.mutation<void, boolean>({
      query: (enabled) => ({ url: '/billing/subscription/auto-renew', method: 'POST', body: { enabled } }),
      invalidatesTags: ['Wallet'],
    }),
    offer: b.query<Offer, string>({
      query: (id) => `/billing/offers/${id}`,
      providesTags: (_r, _e, id) => [{ type: 'Offer', id }, 'Offer'],
    }),
    adminOrders: b.query<{ items: Order[] }, string | void>({
      query: (status) => `/billing/admin/orders${status ? `?status=${status}` : ''}`,
      providesTags: ['Sales'],
    }),
    refundOrder: b.mutation<Order, string>({
      query: (id) => ({ url: `/billing/admin/orders/${id}/refund`, method: 'POST' }),
      invalidatesTags: ['Sales'],
    }),
    revenue: b.query<Revenue, void>({ query: () => '/billing/admin/revenue', providesTags: ['Sales'] }),
  }),
});

export const {
  usePlansQuery,
  useCheckoutMutation,
  useLazyOrderQuery,
  useWalletQuery,
  useAutoRenewMutation,
  useOfferQuery,
  useAdminOrdersQuery,
  useRevenueQuery,
  useRefundOrderMutation,
} = billingApi;
