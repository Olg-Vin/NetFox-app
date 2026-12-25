import {
  Alert,
  AlertIcon,
  Button,
  FormControl,
  FormLabel,
  Input,
  Link as CLink,
  Stack,
} from '@chakra-ui/react';
import { useState, type FormEvent } from 'react';
import { Link, useLocation, useNavigate } from 'react-router-dom';
import { useLoginMutation } from '@/modules/account/api';
import { AuthCard } from '@/modules/account/AuthCard';
import { useFormErrors } from '@/ui/useFormErrors';

export default function LoginPage() {
  const [email, setEmail] = useState('');
  const [password, setPassword] = useState('');
  const [login, { isLoading }] = useLoginMutation();
  const err = useFormErrors();
  const nav = useNavigate();
  const from = (useLocation().state as { from?: string } | null)?.from ?? '/';
  const submit = async (e: FormEvent) => {
    e.preventDefault();
    err.clear();
    try {
      const me = await login({ email, password }).unwrap();
      nav(me.role === 'admin' && from === '/' ? '/admin/titles' : from, { replace: true });
    } catch (x) {
      err.take(x);
    }
  };
  return (
    <AuthCard
      title="Вход"
      subtitle="Продолжите смотреть с того же места."
      footer={
        <>
          Нет аккаунта?{' '}
          <CLink as={Link} to="/register" color="accent" state={{ from }}>
            Зарегистрируйтесь
          </CLink>
        </>
      }
    >
      <Stack as="form" spacing={4} onSubmit={submit} noValidate>
        {err.general && (
          <Alert status="error" borderRadius="lg">
            <AlertIcon />
            {err.general}
          </Alert>
        )}
        <FormControl isRequired>
          <FormLabel>Эл. почта</FormLabel>
          <Input
            type="email"
            autoComplete="email"
            value={email}
            onChange={(e) => setEmail(e.target.value)}
            autoFocus
          />
        </FormControl>
        <FormControl isRequired>
          <FormLabel>Пароль</FormLabel>
          <Input
            type="password"
            autoComplete="current-password"
            value={password}
            onChange={(e) => setPassword(e.target.value)}
          />
        </FormControl>
        <Button type="submit" size="lg" isLoading={isLoading}>
          Войти
        </Button>
      </Stack>
    </AuthCard>
  );
}
