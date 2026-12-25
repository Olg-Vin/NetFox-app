import {
  Alert,
  AlertIcon,
  Button,
  FormControl,
  FormErrorMessage,
  FormHelperText,
  FormLabel,
  Input,
  Link as CLink,
  Stack,
} from '@chakra-ui/react';
import { useState, type FormEvent } from 'react';
import { Link, useLocation, useNavigate } from 'react-router-dom';
import { useRegisterMutation, type RegisterIn } from '@/modules/account/api';
import { AuthCard } from '@/modules/account/AuthCard';
import { useFormErrors } from '@/ui/useFormErrors';

export default function RegisterPage() {
  const [f, setF] = useState<RegisterIn>({ email: '', password: '', display_name: '', birth_date: '' });
  const [register, { isLoading }] = useRegisterMutation();
  const err = useFormErrors();
  const nav = useNavigate();
  const from = (useLocation().state as { from?: string } | null)?.from ?? '/';
  const set = (k: keyof RegisterIn) => (e: { target: { value: string } }) =>
    setF({ ...f, [k]: e.target.value });
  const submit = async (e: FormEvent) => {
    e.preventDefault();
    err.clear();
    try {
      await register(f).unwrap();
      nav(from, { replace: true });
    } catch (x) {
      err.take(x);
    }
  };
  return (
    <AuthCard
      title="Регистрация"
      subtitle="Аккаунт бесплатный, подписку можно оформить потом."
      footer={
        <>
          Уже есть аккаунт?{' '}
          <CLink as={Link} to="/login" color="accent" state={{ from }}>
            Войти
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
        <FormControl isRequired isInvalid={!!err.fields.display_name}>
          <FormLabel>Как к вам обращаться</FormLabel>
          <Input autoComplete="nickname" value={f.display_name} onChange={set('display_name')} autoFocus />
          <FormErrorMessage>{err.fields.display_name}</FormErrorMessage>
        </FormControl>
        <FormControl isRequired isInvalid={!!err.fields.email}>
          <FormLabel>Эл. почта</FormLabel>
          <Input type="email" autoComplete="email" value={f.email} onChange={set('email')} />
          <FormErrorMessage>{err.fields.email}</FormErrorMessage>
        </FormControl>
        <FormControl isRequired isInvalid={!!err.fields.password}>
          <FormLabel>Пароль</FormLabel>
          <Input type="password" autoComplete="new-password" value={f.password} onChange={set('password')} />
          {err.fields.password ? (
            <FormErrorMessage>{err.fields.password}</FormErrorMessage>
          ) : (
            <FormHelperText>Не короче 10 символов, буквы и цифры.</FormHelperText>
          )}
        </FormControl>
        <FormControl isInvalid={!!err.fields.birth_date}>
          <FormLabel>Дата рождения</FormLabel>
          <Input
            type="date"
            value={f.birth_date}
            onChange={set('birth_date')}
            max={new Date().toISOString().slice(0, 10)}
          />
          {err.fields.birth_date ? (
            <FormErrorMessage>{err.fields.birth_date}</FormErrorMessage>
          ) : (
            <FormHelperText>Нужна для фильмов 18+. Без неё витрина покажет всё, кроме 18+.</FormHelperText>
          )}
        </FormControl>
        <Button type="submit" size="lg" isLoading={isLoading}>
          Создать аккаунт
        </Button>
      </Stack>
    </AuthCard>
  );
}
