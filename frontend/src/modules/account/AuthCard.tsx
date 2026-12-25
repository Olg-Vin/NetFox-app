import { Box, Heading, Stack, Text } from '@chakra-ui/react';
import type { ReactNode } from 'react';

export function AuthCard({
  title,
  subtitle,
  children,
  footer,
}: {
  title: string;
  subtitle: string;
  children: ReactNode;
  footer: ReactNode;
}) {
  return (
    <Box maxW="420px" mx="auto" mt={{ base: 4, md: 12 }}>
      <Stack spacing={2} mb={6}>
        <Heading size="lg">{title}</Heading>
        <Text color="fg.subtle">{subtitle}</Text>
      </Stack>
      <Box p={{ base: 5, md: 7 }} bg="bg.panel" borderRadius="2xl" border="1px solid" borderColor="border">
        {children}
      </Box>
      <Text mt={5} textAlign="center" fontSize="sm" color="fg.subtle">
        {footer}
      </Text>
    </Box>
  );
}
