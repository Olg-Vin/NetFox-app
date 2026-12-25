import { lazy } from 'react';
import { createBrowserRouter, RouterProvider } from 'react-router-dom';
import { Shell } from '@/layout/Shell';
import { GuestOnly, RequireAuth } from '@/modules/account/guards';
import { FullPageMessage } from '@/ui/states';
import CatalogPage from '@/modules/catalog/CatalogPage';

// Витрина — в основном чанке (первый экран), остальное — лениво.
const TitlePage = lazy(() => import('@/modules/catalog/TitlePage'));
const SearchPage = lazy(() => import('@/modules/catalog/SearchPage'));
const PlayerPage = lazy(() => import('@/modules/player/PlayerPage'));
const WatchlistPage = lazy(() => import('@/modules/player/WatchlistPage'));
const LoginPage = lazy(() => import('@/modules/account/LoginPage'));
const RegisterPage = lazy(() => import('@/modules/account/RegisterPage'));
const CabinetPage = lazy(() => import('@/modules/account/CabinetPage'));
const PlansPage = lazy(() => import('@/modules/billing/PlansPage'));
const AdminTitlesPage = lazy(() => import('@/modules/admin/AdminTitlesPage'));
const AdminTitleEditor = lazy(() => import('@/modules/admin/AdminTitleEditor'));
const AdminSalesPage = lazy(() => import('@/modules/admin/AdminSalesPage'));

const router = createBrowserRouter([
  {
    element: <Shell />,
    children: [
      { index: true, element: <CatalogPage /> },
      { path: 'films', element: <CatalogPage kind="film" /> },
      { path: 'series', element: <CatalogPage kind="series" /> },
      { path: 'search', element: <SearchPage /> },
      { path: 'title/:id', element: <TitlePage /> },
      { path: 'plans', element: <PlansPage /> },
      {
        path: 'login',
        element: (
          <GuestOnly>
            <LoginPage />
          </GuestOnly>
        ),
      },
      {
        path: 'register',
        element: (
          <GuestOnly>
            <RegisterPage />
          </GuestOnly>
        ),
      },
      {
        path: 'watch/:id',
        element: (
          <RequireAuth>
            <PlayerPage />
          </RequireAuth>
        ),
      },
      {
        path: 'watchlist',
        element: (
          <RequireAuth>
            <WatchlistPage />
          </RequireAuth>
        ),
      },
      {
        path: 'cabinet',
        element: (
          <RequireAuth>
            <CabinetPage />
          </RequireAuth>
        ),
      },
      {
        path: 'admin/titles',
        element: (
          <RequireAuth role="admin">
            <AdminTitlesPage />
          </RequireAuth>
        ),
      },
      {
        path: 'admin/titles/new',
        element: (
          <RequireAuth role="admin">
            <AdminTitleEditor />
          </RequireAuth>
        ),
      },
      {
        path: 'admin/titles/:id',
        element: (
          <RequireAuth role="admin">
            <AdminTitleEditor />
          </RequireAuth>
        ),
      },
      {
        path: 'admin/sales',
        element: (
          <RequireAuth role="admin">
            <AdminSalesPage />
          </RequireAuth>
        ),
      },
      {
        path: '*',
        element: (
          <FullPageMessage
            code="404"
            title="Такой страницы нет"
            text="Возможно, ссылка устарела или фильм сняли с показа."
          />
        ),
      },
    ],
  },
]);

export function App() {
  return <RouterProvider router={router} />;
}
