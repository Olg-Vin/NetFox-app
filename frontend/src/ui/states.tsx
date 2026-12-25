import {
  Alert,
  AlertDescription,
  AlertIcon,
  Box,
  Button,
  Center,
  Heading,
  Spinner,
  Stack,
  Text,
} from '@chakra-ui/react';
import type { ReactNode } from 'react';
import { Link } from 'react-router-dom';
import { problemText } from '@/core/problem';

export const Loading = ({ label = 'Загружаем…' }: { label?: string }) => (
  <Center py={16} aria-busy="true">
    <Stack align="center" spacing={3}>
      <Spinner color="accent" thickness="3px" size="lg" />
      <Text color="fg.subtle" fontSize="sm">
        {label}
      </Text>
    </Stack>
  </Center>
);

export function ErrorBox({
  error,
  onRetry,
}: {
  error: Parameters<typeof problemText>[0];
  onRetry?: () => void;
}) {
  return (
    <Alert status="error" borderRadius="lg" variant="subtle" alignItems="center">
      <AlertIcon />
      <AlertDescription flex="1">{problemText(error)}</AlertDescription>
      {onRetry && (
        <Button size="sm" variant="outline" colorScheme="red" onClick={onRetry}>
          Повторить
        </Button>
      )}
    </Alert>
  );
}

export function Empty({ title, text, action }: { title: string; text?: string; action?: ReactNode }) {
  return (
    <Box
      textAlign="center"
      py={14}
      px={6}
      borderRadius="2xl"
      border="1px dashed"
      borderColor="whiteAlpha.200"
    >
      <Heading size="sm" mb={2}>
        {title}
      </Heading>
      {text && (
        <Text color="fg.subtle" maxW="md" mx="auto" mb={action ? 5 : 0}>
          {text}
        </Text>
      )}
      {action}
    </Box>
  );
}

export function FullPageMessage({ code, title, text }: { code: string; title: string; text: string }) {
  return (
    <Center minH="60vh">
      <Stack align="center" textAlign="center" spacing={4} maxW="md">
        <Text fontFamily="heading" fontSize="6xl" color="accent" lineHeight={1}>
          {code}
        </Text>
        <Heading size="md">{title}</Heading>
        <Text color="fg.subtle">{text}</Text>
        <Button as={Link} to="/">
          На витрину
        </Button>
      </Stack>
    </Center>
  );
}
