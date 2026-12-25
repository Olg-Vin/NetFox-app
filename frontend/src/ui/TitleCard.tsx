import { Box, LinkBox, LinkOverlay, Text } from '@chakra-ui/react';
import { Link } from 'react-router-dom';
import { Poster } from '@/ui/Poster';
import type { Kind } from '@/core/types';

interface Props {
  id: string;
  name: string;
  hue: number;
  src?: string;
  year?: number;
  age?: number;
  kind?: Kind;
  progress?: number;
  caption?: string;
  available?: boolean;
  to?: string;
}

export function TitleCard({
  id,
  name,
  hue,
  src,
  year,
  age,
  kind,
  progress,
  caption,
  available = true,
  to,
}: Props) {
  return (
    <LinkBox
      as="article"
      role="group"
      transition="transform .18s ease"
      _hover={{ transform: available ? 'translateY(-4px)' : undefined }}
    >
      <Poster
        name={name}
        hue={hue}
        src={src}
        year={year}
        age={age}
        kind={kind}
        progress={progress}
        dim={!available}
      />
      <Box mt={2}>
        <LinkOverlay
          as={Link}
          to={to ?? `/title/${id}`}
          _focusVisible={{ outline: '2px solid', outlineColor: 'accent' }}
        >
          <Text fontSize="sm" fontWeight={600} noOfLines={1} _groupHover={{ color: 'accent' }}>
            {name}
          </Text>
        </LinkOverlay>
        {caption && (
          <Text fontSize="xs" color="fg.subtle" noOfLines={1}>
            {caption}
          </Text>
        )}
      </Box>
    </LinkBox>
  );
}
