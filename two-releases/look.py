from importlib.machinery import SourceFileLoader as L
t = L('t', '/home/user/tools/two-releases.py').load_module()
for name, script in {
  'control':        '5:make,create 6:switch-a 5:look 6:look',
  'label':          '5:make,create 5:switch-b 6:point-2 5:look 6:look 6:switch-a 5:look',
  'label capital':  '5:make,create 6:point-8 5:look 6:look',
  'contact':        '5:make,create 6:contact 5:look 6:look',
  'contact by 5':   '5:make,create 5:contact 5:look',
  'web':            '5:make,create 6:web 5:look 6:look',
  'user in meta':   '5:make,create 6:meta-user 5:look',
}.items():
    print('==', name)
    for it, lines in t.play('look-' + name.replace(' ', '-'), script):
        print('  ', it); [print('       ', l) for l in lines]
