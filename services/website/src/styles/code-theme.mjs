const colour = (scope, foreground) => ({ scope, settings: { foreground } });
export default {
  name: 'esuyo',
  type: 'dark',
  colors: { 'editor.background': '#1C1915', 'editor.foreground': '#F2EEE7' },
  tokenColors: [
    colour(['comment'], '#9A9287'),
    colour(['keyword', 'storage.type', 'storage.modifier'], '#F5B544'),
    colour(['keyword.operator'], '#F2EEE7'),
    colour(['string'], '#A8D08D'),
    colour(['constant.numeric', 'constant.language'], '#E8C99B'),
  ],
};
