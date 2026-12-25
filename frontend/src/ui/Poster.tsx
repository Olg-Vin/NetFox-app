import { Box, Image, Text } from '@chakra-ui/react';
import { useState } from 'react';
import type { Kind } from '@/core/types';

interface Props {
  name: string;
  hue: number;
  src?: string;
  year?: number;
  age?: number;
  kind?: Kind;
  progress?: number; // 0..1
  dim?: boolean;
  /** Подпись поверх картинки нужна только для заглушки: на настоящем постере название уже есть. */
  caption?: boolean;
}

/**
 * Постер тайтла: картинка, которую загрузил администратор, а если её нет
 * (или она не загрузилась) — заглушка из названия и оттенка.
 */
export function Poster({ name, hue, src, year, age, kind, progress, dim, caption = true }: Props) {
  const [broken, setBroken] = useState(false);
  const img = src && !broken;
  const h2 = (hue + 40) % 360;
  return (
    <Box
      position="relative"
      w="100%"
      pt="150%"
      borderRadius="xl"
      overflow="hidden"
      bg={`linear-gradient(160deg, hsl(${hue} 55% 34%) 0%, hsl(${h2} 45% 16%) 62%, hsl(${h2} 35% 8%) 100%)`}
      boxShadow="0 10px 30px -12px rgba(0,0,0,.8)"
      filter={dim ? 'grayscale(0.9) brightness(0.55)' : undefined}
    >
      {img ? (
        <Image
          src={src}
          alt={`Постер: ${name}`}
          position="absolute"
          inset={0}
          w="100%"
          h="100%"
          objectFit="cover"
          loading="lazy"
          onError={() => setBroken(true)}
        />
      ) : (
        <>
          <Box
            position="absolute"
            inset={0}
            bg={`radial-gradient(circle at 78% 18%, hsl(${hue} 90% 70% / .35), transparent 45%)`}
          />
          {caption && (
            <Box position="absolute" left={3} right={3} bottom={progress !== undefined ? 5 : 3}>
              {kind && (
                <Text
                  fontSize="2xs"
                  textTransform="uppercase"
                  letterSpacing="0.14em"
                  color="whiteAlpha.700"
                  mb={1}
                >
                  {kind === 'film' ? 'фильм' : 'сериал'}
                  {year ? ` · ${year}` : ''}
                </Text>
              )}
              <Text
                fontFamily="heading"
                fontWeight={700}
                fontSize={{ base: 'sm', md: 'md' }}
                lineHeight="1.15"
                noOfLines={3}
              >
                {name}
              </Text>
            </Box>
          )}
        </>
      )}
      {age !== undefined && (
        <Box
          position="absolute"
          top={2}
          right={2}
          px={1.5}
          py={0.5}
          fontSize="2xs"
          fontWeight={700}
          borderRadius="md"
          bg="blackAlpha.700"
          border="1px solid"
          borderColor="whiteAlpha.300"
        >
          {age}+
        </Box>
      )}
      {progress !== undefined && (
        <Box position="absolute" left={0} right={0} bottom={0} h="4px" bg="blackAlpha.600">
          <Box h="100%" w={`${Math.min(100, Math.max(2, progress * 100))}%`} bg="accent" />
        </Box>
      )}
    </Box>
  );
}
