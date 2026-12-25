import { extendTheme, type ThemeConfig } from '@chakra-ui/react';

const config: ThemeConfig = { initialColorMode: 'dark', useSystemColorMode: false };

// Тёмная «зальная» палитра: фон почти чёрный с фиолетовым оттенком,
// акцент — тёплый янтарный, как свет проектора.
export const theme = extendTheme({
  config,
  // Широкие и ультраширокие мониторы: без этих ступеней контент оставался
  // колонкой 1400px у левого края, а правая половина экрана пустовала.
  breakpoints: {
    base: '0em',
    sm: '30em',
    md: '48em',
    lg: '62em',
    xl: '80em',
    '2xl': '96em',
    '3xl': '120em',
    '4xl': '160em',
  },
  fonts: {
    heading: `'Unbounded', 'Golos Text', system-ui, sans-serif`,
    body: `'Golos Text', system-ui, -apple-system, 'Segoe UI', sans-serif`,
  },
  colors: {
    amber: {
      50: '#fff8e6',
      100: '#feebbf',
      200: '#fbd98a',
      300: '#f8c75a',
      400: '#f4b740',
      500: '#e09c1c',
      600: '#b97b12',
      700: '#8c5b0d',
      800: '#5f3d08',
      900: '#352104',
    },
    ink: {
      50: '#f3f2f7',
      100: '#d9d6e3',
      200: '#b3aec6',
      300: '#8a84a3',
      400: '#655f7e',
      500: '#47425c',
      600: '#322e43',
      700: '#24212f',
      800: '#191721',
      900: '#0f0e13',
    },
  },
  semanticTokens: {
    colors: {
      'bg.canvas': 'ink.900',
      'bg.panel': 'ink.800',
      'bg.raised': 'ink.700',
      'fg.muted': 'ink.200',
      'fg.subtle': 'ink.300',
      accent: 'amber.400',
      border: 'whiteAlpha.100',
    },
  },
  styles: {
    global: {
      html: { fontSize: { base: '16px', '3xl': '17px', '4xl': '18px' } },
      body: { bg: 'bg.canvas', color: 'ink.50' },
      '::selection': { bg: 'amber.400', color: 'ink.900' },
    },
  },
  components: {
    Button: { defaultProps: { colorScheme: 'amber' }, baseStyle: { borderRadius: 'lg' } },
    Input: { defaultProps: { focusBorderColor: 'amber.400' } },
    Select: { defaultProps: { focusBorderColor: 'amber.400' } },
    Textarea: { defaultProps: { focusBorderColor: 'amber.400' } },
    Tabs: { defaultProps: { colorScheme: 'amber' } },
    Checkbox: { defaultProps: { colorScheme: 'amber' } },
    Switch: { defaultProps: { colorScheme: 'amber' } },
    Heading: { baseStyle: { letterSpacing: '-0.02em', fontWeight: 700 } },
  },
});
