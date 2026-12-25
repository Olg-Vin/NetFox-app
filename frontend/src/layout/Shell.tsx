import {
  Avatar,
  Box,
  Button,
  Drawer,
  DrawerBody,
  DrawerContent,
  DrawerOverlay,
  Flex,
  HStack,
  Icon,
  IconButton,
  Input,
  InputGroup,
  InputLeftElement,
  Menu,
  MenuButton,
  MenuDivider,
  MenuItem,
  MenuList,
  Stack,
  Text,
  useDisclosure,
} from '@chakra-ui/react';
import { Suspense, useEffect, useState, type FormEvent } from 'react';
import type { IconType } from 'react-icons';
import {
  FiBarChart2,
  FiBookmark,
  FiFilm,
  FiFolder,
  FiHome,
  FiMenu,
  FiSearch,
  FiTv,
  FiUser,
} from 'react-icons/fi';
import { Link, NavLink, Outlet, useLocation, useNavigate, useSearchParams } from 'react-router-dom';
import { useLogoutMutation, useMeQuery } from '@/modules/account/api';
import { Loading } from '@/ui/states';

interface NavItem {
  to: string;
  label: string;
  icon: IconType;
}

const viewerNav: NavItem[] = [
  { to: '/', label: 'Витрина', icon: FiHome },
  { to: '/films', label: 'Фильмы', icon: FiFilm },
  { to: '/series', label: 'Сериалы', icon: FiTv },
  { to: '/watchlist', label: 'Смотреть позже', icon: FiBookmark },
  { to: '/cabinet', label: 'Кабинет', icon: FiUser },
];
const adminNav: NavItem[] = [
  { to: '/admin/titles', label: 'Каталог', icon: FiFolder },
  { to: '/admin/sales', label: 'Продажи', icon: FiBarChart2 },
];

function Logo() {
  return (
    <HStack as={Link} to="/" spacing={2.5} px={3} py={2} _hover={{ textDecoration: 'none' }}>
      <Box w="30px" h="22px" border="2px solid" borderColor="accent" borderRadius="md" position="relative">
        <Box
          position="absolute"
          left="10px"
          top="4px"
          w={0}
          h={0}
          borderTop="5px solid transparent"
          borderBottom="5px solid transparent"
          borderLeft="8px solid"
          borderLeftColor="accent"
        />
      </Box>
      <Text fontFamily="heading" fontWeight={700} fontSize="lg" letterSpacing="-0.03em">
        NetFox
      </Text>
    </HStack>
  );
}

function NavList({ items, title, onPick }: { items: NavItem[]; title?: string; onPick?: () => void }) {
  return (
    <Stack spacing={0.5}>
      {title && (
        <Text
          px={3}
          pt={5}
          pb={1.5}
          fontSize="2xs"
          textTransform="uppercase"
          letterSpacing="0.16em"
          color="fg.subtle"
        >
          {title}
        </Text>
      )}
      {items.map((i) => (
        <Box
          key={i.to}
          as={NavLink}
          to={i.to}
          end={i.to === '/'}
          onClick={onPick}
          display="flex"
          alignItems="center"
          gap={3}
          px={3}
          py={2.5}
          borderRadius="lg"
          fontSize="sm"
          fontWeight={500}
          color="fg.muted"
          _hover={{ bg: 'whiteAlpha.50', color: 'white' }}
          sx={{
            '&.active': {
              bg: 'whiteAlpha.100',
              color: 'white',
              boxShadow: 'inset 3px 0 0 var(--chakra-colors-amber-400)',
            },
          }}
        >
          <Icon as={i.icon} boxSize={4} />
          {i.label}
        </Box>
      ))}
    </Stack>
  );
}

function Sidebar({ onPick }: { onPick?: () => void }) {
  const { data: me } = useMeQuery();
  return (
    <Flex direction="column" h="100%" px={3} py={4}>
      <Logo />
      <Box mt={4} flex="1">
        <NavList items={viewerNav} onPick={onPick} />
        {me?.role === 'admin' && <NavList items={adminNav} title="Администрирование" onPick={onPick} />}
      </Box>
      <Text px={3} fontSize="2xs" color="fg.subtle">
        Учебный проект · видео демонстрационное
      </Text>
    </Flex>
  );
}

function Search() {
  const nav = useNavigate();
  const [sp] = useSearchParams();
  const loc = useLocation();
  const [q, setQ] = useState(sp.get('q') ?? '');
  useEffect(() => {
    if (loc.pathname !== '/search') setQ('');
  }, [loc.pathname]);
  const submit = (e: FormEvent) => {
    e.preventDefault();
    const v = q.trim();
    nav(v ? `/search?q=${encodeURIComponent(v)}` : '/');
  };
  return (
    <Box as="form" onSubmit={submit} role="search" flex="1" maxW="lg">
      <InputGroup size="md">
        <InputLeftElement pointerEvents="none">
          <Icon as={FiSearch} color="fg.subtle" />
        </InputLeftElement>
        <Input
          value={q}
          onChange={(e) => setQ(e.target.value)}
          placeholder="Название, жанр, оригинальное название…"
          aria-label="Поиск по каталогу"
          bg="bg.panel"
          border="1px solid"
          borderColor="border"
          borderRadius="full"
        />
      </InputGroup>
    </Box>
  );
}

function UserMenu() {
  const { data: me, isLoading } = useMeQuery();
  const [logout] = useLogoutMutation();
  const nav = useNavigate();
  const loc = useLocation();
  if (isLoading) return null;
  if (!me)
    return (
      <HStack>
        <Button
          as={Link}
          to="/login"
          state={{ from: loc.pathname }}
          variant="ghost"
          colorScheme="gray"
          size="sm"
        >
          Войти
        </Button>
        <Button as={Link} to="/register" size="sm" display={{ base: 'none', sm: 'inline-flex' }}>
          Регистрация
        </Button>
      </HStack>
    );
  return (
    <Menu placement="bottom-end">
      <MenuButton aria-label="Меню пользователя">
        <HStack spacing={2}>
          <Avatar size="sm" name={me.display_name} bg="amber.400" color="ink.900" />
          <Text fontSize="sm" display={{ base: 'none', md: 'block' }}>
            {me.display_name}
          </Text>
        </HStack>
      </MenuButton>
      <MenuList bg="bg.panel" borderColor="border">
        <MenuItem bg="transparent" as={Link} to="/cabinet">
          Личный кабинет
        </MenuItem>
        <MenuItem bg="transparent" as={Link} to="/plans">
          Подписка
        </MenuItem>
        <MenuDivider />
        <MenuItem
          bg="transparent"
          onClick={async () => {
            await logout()
              .unwrap()
              .catch(() => undefined);
            nav('/');
          }}
        >
          Выйти
        </MenuItem>
      </MenuList>
    </Menu>
  );
}

export function Shell() {
  const drawer = useDisclosure();
  const loc = useLocation();
  const immersive = loc.pathname.startsWith('/watch/');
  return (
    <Flex minH="100vh">
      {!immersive && (
        <Box
          as="nav"
          aria-label="Основная навигация"
          w="232px"
          flexShrink={0}
          display={{ base: 'none', lg: 'block' }}
          position="sticky"
          top={0}
          h="100vh"
          borderRight="1px solid"
          borderColor="border"
          bg="bg.canvas"
        >
          <Sidebar />
        </Box>
      )}
      <Drawer isOpen={drawer.isOpen} onClose={drawer.onClose} placement="left">
        <DrawerOverlay />
        <DrawerContent bg="bg.canvas" maxW="260px">
          <DrawerBody p={0}>
            <Sidebar onPick={drawer.onClose} />
          </DrawerBody>
        </DrawerContent>
      </Drawer>
      <Box flex="1" minW={0}>
        {!immersive && (
          <Flex
            as="header"
            position="sticky"
            top={0}
            zIndex="sticky"
            align="center"
            gap={3}
            px={{ base: 3, md: 8 }}
            py={3}
            bg="rgba(15,14,19,.82)"
            backdropFilter="saturate(160%) blur(12px)"
            borderBottom="1px solid"
            borderColor="border"
          >
            <IconButton
              aria-label="Открыть меню"
              icon={<FiMenu />}
              variant="ghost"
              colorScheme="gray"
              display={{ base: 'inline-flex', lg: 'none' }}
              onClick={drawer.onOpen}
            />
            <Search />
            <Box ml="auto">
              <UserMenu />
            </Box>
          </Flex>
        )}
        <Box
          as="main"
          px={immersive ? 0 : { base: 3, md: 8 }}
          py={immersive ? 0 : { base: 5, md: 8 }}
          maxW={immersive ? 'none' : { base: '1400px', '2xl': '1600px', '3xl': '1960px', '4xl': '2480px' }}
          mx="auto"
          w="100%"
        >
          <Suspense fallback={<Loading />}>
            <Outlet />
          </Suspense>
        </Box>
      </Box>
    </Flex>
  );
}
