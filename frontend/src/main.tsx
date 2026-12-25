import { ChakraProvider, ColorModeScript } from '@chakra-ui/react';
import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import { Provider } from 'react-redux';
import { App } from '@/App';
import { store } from '@/core/store';
import { theme } from '@/core/theme';

const root = document.getElementById('root');
if (!root) throw new Error('#root not found');

createRoot(root).render(
  <StrictMode>
    <ColorModeScript initialColorMode={theme.config.initialColorMode} />
    <Provider store={store}>
      <ChakraProvider
        theme={theme}
        toastOptions={{ defaultOptions: { position: 'bottom-right', isClosable: true } }}
      >
        <App />
      </ChakraProvider>
    </Provider>
  </StrictMode>,
);
