import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';

import { DetailContent } from './DetailSheet';

describe('DetailContent', () => {
  it('renders description and info rows when node is selected', () => {
    const html = renderToStaticMarkup(
      <DetailContent
        node={{
          title: 'capture',
          kind: 'stage',
          note: 'Captura a imagem publicada',
          rows: [
            { label: 'Comando', value: 'pipeline-capture', icon: '▣' },
            { label: 'Timeout', value: '60000 ms', icon: '⏱' },
          ],
        }}
      />,
    );

    expect(html).toContain('Descrição');
    expect(html).toContain('Captura a imagem publicada');
    expect(html).toContain('Informações');
    expect(html).toContain('Comando');
    expect(html).toContain('pipeline-capture');
    expect(html).toContain('Timeout');
  });

  it('shows empty description message when note is missing', () => {
    const html = renderToStaticMarkup(
      <DetailContent
        node={{ title: 'deploy', kind: 'stage', rows: [{ label: 'Comando', value: 'deploy' }] }}
      />,
    );

    expect(html).toContain('Sem descrição configurada.');
    expect(html).toContain('deploy');
  });
});
